"""
Tests for the reconciliation engine.
Verifies: known discrepancies detected with >99.5% recall.
"""
import io
import os
import csv
import uuid
import tempfile
from datetime import datetime, date, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, patch, MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import pytest_asyncio
from sqlalchemy import text

from api.models.orm import Account, Transaction, JournalEntry


async def _seed_settled_transactions(db, count: int, run_date: date):
    """Insert settled transactions for reconciliation testing."""
    payer = Account(id=uuid.uuid4(), name="Recon Payer", type="asset")
    payee = Account(id=uuid.uuid4(), name="Recon Payee", type="asset")
    db.add(payer)
    db.add(payee)

    txns = []
    for i in range(count):
        idem_key = f"recon-txn-{i:06d}"
        amount = Decimal("100.00") + Decimal(str(i % 50))
        txn = Transaction(
            id=uuid.uuid4(),
            idempotency_key=idem_key,
            status="settled",
            amount=amount,
            currency="USD",
            payer_account_id=payer.id,
            payee_account_id=payee.id,
            settled_at=datetime.combine(run_date, datetime.min.time(), tzinfo=timezone.utc),
        )
        db.add(txn)
        txns.append(txn)
    await db.flush()
    return txns


def _make_parquet(txns: list, discrepancy_rate: float = 0.0) -> Path:
    """Create a Parquet settlement file with optional discrepancies."""
    import random
    random.seed(99)

    rows = []
    disc_count = 0
    for txn in txns:
        amount = float(txn.amount)
        if random.random() < discrepancy_rate:
            amount = round(amount * 1.05, 2)
            disc_count += 1
        rows.append({
            "reference_id": txn.idempotency_key,
            "amount": amount,
            "currency": "USD",
        })

    df = pd.DataFrame(rows)
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
        path = Path(f.name)
    pq.write_table(pa.Table.from_pandas(df), str(path))
    return path, disc_count


class TestReconciliation:

    @pytest.mark.asyncio
    async def test_perfect_match(self, db):
        """All records match — 100% match rate, 0 discrepancies."""
        from reconciliation.engine import run_reconciliation

        run_date = date(2024, 6, 1)
        txns = await _seed_settled_transactions(db, 50, run_date)
        parquet_path, _ = _make_parquet(txns, discrepancy_rate=0.0)

        try:
            run = await run_reconciliation(db, "visa", parquet_path, run_date)
            assert run.matched_records == 50
            assert int(run.discrepancy_count) == 0
            assert run.match_rate == Decimal("1.0000")
            assert run.status == "completed"
        finally:
            parquet_path.unlink(missing_ok=True)

    @pytest.mark.asyncio
    async def test_known_discrepancies_detected(self, db):
        """
        Verify >99.5% recall: inject 2% discrepancies, verify all are caught.
        """
        from reconciliation.engine import run_reconciliation

        run_date = date(2024, 6, 2)
        txns = await _seed_settled_transactions(db, 100, run_date)
        parquet_path, injected_disc = _make_parquet(txns, discrepancy_rate=0.02)

        try:
            run = await run_reconciliation(db, "mastercard", parquet_path, run_date)
            detected = int(run.discrepancy_count)

            # Recall = detected / injected >= 0.995
            if injected_disc > 0:
                recall = detected / injected_disc
                assert recall >= 0.995, (
                    f"Recall {recall:.4f} below 0.995: detected={detected} injected={injected_disc}"
                )
        finally:
            parquet_path.unlink(missing_ok=True)

    @pytest.mark.asyncio
    async def test_missing_settlement_detected(self, db):
        """Internal transactions with no settlement entry are flagged as missing_settlement."""
        from reconciliation.engine import run_reconciliation

        run_date = date(2024, 6, 3)
        txns = await _seed_settled_transactions(db, 10, run_date)

        # Settlement file only contains 8 of the 10 transactions
        rows = [
            {"reference_id": txn.idempotency_key, "amount": float(txn.amount), "currency": "USD"}
            for txn in txns[:8]
        ]
        df = pd.DataFrame(rows)
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            path = Path(f.name)
        pq.write_table(pa.Table.from_pandas(df), str(path))

        try:
            run = await run_reconciliation(db, "amex", path, run_date)
            assert int(run.discrepancy_count) == 2  # 2 missing settlements
        finally:
            path.unlink(missing_ok=True)

    @pytest.mark.asyncio
    async def test_missing_internal_detected(self, db):
        """Settlement records not in internal ledger are flagged as missing_internal."""
        from reconciliation.engine import run_reconciliation

        run_date = date(2024, 6, 4)
        txns = await _seed_settled_transactions(db, 5, run_date)

        # Add extra records in settlement file that are not in internal ledger
        rows = [
            {"reference_id": txn.idempotency_key, "amount": float(txn.amount), "currency": "USD"}
            for txn in txns
        ]
        # Add 2 ghost records
        rows.append({"reference_id": "ghost-ref-1", "amount": 50.0, "currency": "USD"})
        rows.append({"reference_id": "ghost-ref-2", "amount": 75.0, "currency": "USD"})

        df = pd.DataFrame(rows)
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            path = Path(f.name)
        pq.write_table(pa.Table.from_pandas(df), str(path))

        try:
            run = await run_reconciliation(db, "visa", path, run_date)
            assert int(run.discrepancy_count) == 2
        finally:
            path.unlink(missing_ok=True)

    @pytest.mark.asyncio
    async def test_run_status_completed_on_success(self, db):
        from reconciliation.engine import run_reconciliation

        run_date = date(2024, 6, 5)
        txns = await _seed_settled_transactions(db, 10, run_date)
        parquet_path, _ = _make_parquet(txns)

        try:
            run = await run_reconciliation(db, "visa", parquet_path, run_date)
            assert run.status == "completed"
            assert run.completed_at is not None
        finally:
            parquet_path.unlink(missing_ok=True)
