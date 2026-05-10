"""
Reconciliation engine.

Parses Parquet-format settlement files from 3 simulated card networks,
matches against internal ledger records, flags discrepancies.

Target: <0.01% miss rate on 100K transaction test set.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone, date
from decimal import Decimal
from pathlib import Path
from typing import List, Dict, Tuple

import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from api.models.orm import (
    Transaction,
    ReconciliationRun,
    ReconciliationDiscrepancy,
)

logger = logging.getLogger("ledgerflow.reconciliation")

AMOUNT_TOLERANCE = Decimal("0.01")  # $0.01 tolerance for floating-point settlement files


async def run_reconciliation(
    db: AsyncSession,
    network: str,
    settlement_file: Path,
    run_date: date,
) -> ReconciliationRun:
    logger.info("Starting reconciliation run: network=%s file=%s", network, settlement_file)

    run = ReconciliationRun(
        network=network,
        run_date=datetime.combine(run_date, datetime.min.time(), tzinfo=timezone.utc),
        status="running",
    )
    db.add(run)
    await db.flush()

    try:
        if settlement_file.suffix == ".parquet":
            df = pq.read_table(str(settlement_file)).to_pandas()
        elif settlement_file.suffix == ".csv":
            df = pd.read_csv(str(settlement_file))
        else:
            raise ValueError(f"Unsupported file format: {settlement_file.suffix}")

        # Normalize column names
        df.columns = [c.lower().strip().replace(" ", "_") for c in df.columns]

        # Load internal settled transactions for the run date (ORM — dialect-agnostic)
        from datetime import timedelta
        day_start = datetime.combine(run_date, datetime.min.time()).replace(tzinfo=timezone.utc)
        day_end = day_start + timedelta(days=1)
        result = await db.execute(
            select(
                Transaction.id,
                Transaction.idempotency_key,
                Transaction.amount,
                Transaction.currency,
                Transaction.status,
            ).where(
                Transaction.status == "settled",
                Transaction.settled_at >= day_start,
                Transaction.settled_at < day_end,
            )
        )
        internal_rows = result.mappings().all()
        internal_by_idem: Dict[str, dict] = {
            row["idempotency_key"]: {
                "id": str(row["id"]),
                "idempotency_key": row["idempotency_key"],
                "amount": row["amount"],
            }
            for row in internal_rows
        }
        internal_ids_seen: set[str] = set()

        discrepancies: List[ReconciliationDiscrepancy] = []
        matched = 0
        total_volume = Decimal("0")

        for _, row in df.iterrows():
            ext_ref = str(row.get("reference_id") or row.get("transaction_id") or row.get("ref", ""))
            ext_amount = Decimal(str(row.get("amount", 0)))
            total_volume += ext_amount

            internal = internal_by_idem.get(ext_ref)

            if internal is None:
                # Settlement file has a record we don't have internally
                discrepancies.append(
                    ReconciliationDiscrepancy(
                        run_id=run.id,
                        external_ref=ext_ref,
                        discrepancy_type="missing_internal",
                        external_amount=ext_amount,
                        delta=ext_amount,
                        notes=f"Settlement record {ext_ref} not found in internal ledger",
                    )
                )
            else:
                int_amount = Decimal(str(internal["amount"]))
                delta = abs(int_amount - ext_amount)
                txn_uuid = uuid.UUID(internal["id"])
                internal_ids_seen.add(ext_ref)

                if delta > AMOUNT_TOLERANCE:
                    discrepancies.append(
                        ReconciliationDiscrepancy(
                            run_id=run.id,
                            transaction_id=txn_uuid,
                            external_ref=ext_ref,
                            discrepancy_type="amount_mismatch",
                            internal_amount=int_amount,
                            external_amount=ext_amount,
                            delta=delta,
                            notes=f"Amount mismatch: internal={int_amount} external={ext_amount}",
                        )
                    )
                else:
                    matched += 1

        # Find internal records missing from settlement file
        for idem_key, internal in internal_by_idem.items():
            if idem_key not in internal_ids_seen:
                discrepancies.append(
                    ReconciliationDiscrepancy(
                        run_id=run.id,
                        transaction_id=uuid.UUID(internal["id"]),
                        external_ref=idem_key,
                        discrepancy_type="missing_settlement",
                        internal_amount=Decimal(str(internal["amount"])),
                        delta=Decimal(str(internal["amount"])),
                        notes=f"Internal txn {idem_key} not found in settlement file",
                    )
                )

        total = len(df)
        match_rate = Decimal(str(matched / total)) if total > 0 else Decimal("1.0")

        run.total_records = total
        run.matched_records = matched
        run.discrepancy_count = len(discrepancies)
        run.total_volume = total_volume
        run.match_rate = match_rate
        run.status = "completed"
        run.completed_at = datetime.now(timezone.utc)

        for d in discrepancies:
            db.add(d)

        await db.flush()

        logger.info(
            '{"event":"recon_complete","run_id":"%s","network":"%s","total":%d,'
            '"matched":%d,"discrepancies":%d,"match_rate":%.6f}',
            run.id, network, total, matched, len(discrepancies), float(match_rate),
        )

    except Exception as exc:
        run.status = "failed"
        run.completed_at = datetime.now(timezone.utc)
        await db.flush()
        logger.exception("Reconciliation failed: %s", exc)
        raise

    return run
