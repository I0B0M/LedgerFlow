#!/usr/bin/env python3
"""
Synthetic data generator for LedgerFlow.

Generates:
  - 100K transactions across 10 accounts with realistic amount distributions
  - Settlement CSV + Parquet files in Visa/Mastercard/Amex format
  - Intentional 0.5% discrepancy rate
  - Loads all transactions into PostgreSQL via the API or directly
"""
from __future__ import annotations

import csv
import io
import json
import logging
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import List, Tuple, Dict

import numpy as np
import pandas as pd
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("ledgerflow.datagen")

# ─── Config ───────────────────────────────────────────────────────────────────
POSTGRES_DSN = dict(
    host=os.environ.get("POSTGRES_HOST", "localhost"),
    port=int(os.environ.get("POSTGRES_PORT", 5432)),
    dbname=os.environ.get("POSTGRES_DB", "ledgerflow"),
    user=os.environ.get("POSTGRES_USER", "ledger"),
    password=os.environ.get("POSTGRES_PASSWORD", "ledgerpass"),
)

SETTLEMENT_DIR = Path(os.environ.get("SETTLEMENT_DIR", "/app/settlement_files"))
API_BASE = os.environ.get("API_BASE_URL", "http://ledgerflow-api:8000")
NUM_TRANSACTIONS = int(os.environ.get("NUM_TRANSACTIONS", 100_000))
DISCREPANCY_RATE = float(os.environ.get("DISCREPANCY_RATE", 0.005))  # 0.5%

ACCOUNT_IDS = [f"0000000{i:017d}".replace("0000000", "00000000-0000-0000-0000-0000000000")
               for i in range(1, 11)]
# Hardcoded UUIDs matching init.sql seed
ACCOUNT_IDS = [
    "00000000-0000-0000-0000-000000000001",
    "00000000-0000-0000-0000-000000000002",
    "00000000-0000-0000-0000-000000000003",
    "00000000-0000-0000-0000-000000000004",
    "00000000-0000-0000-0000-000000000005",
    "00000000-0000-0000-0000-000000000006",
    "00000000-0000-0000-0000-000000000007",
    "00000000-0000-0000-0000-000000000008",
    "00000000-0000-0000-0000-000000000009",
    "00000000-0000-0000-0000-000000000010",
]

random.seed(42)
np.random.seed(42)


def generate_amount() -> Decimal:
    """Realistic payment amount distribution: mostly small, some large."""
    roll = random.random()
    if roll < 0.60:
        return Decimal(str(round(random.uniform(1.0, 100.0), 2)))
    elif roll < 0.90:
        return Decimal(str(round(random.uniform(100.0, 1000.0), 2)))
    elif roll < 0.99:
        return Decimal(str(round(random.uniform(1000.0, 10000.0), 2)))
    else:
        return Decimal(str(round(random.uniform(10000.0, 50000.0), 2)))


def wait_for_db(max_attempts: int = 30) -> psycopg2.extensions.connection:
    for attempt in range(1, max_attempts + 1):
        try:
            conn = psycopg2.connect(**POSTGRES_DSN)
            logger.info("Connected to PostgreSQL")
            return conn
        except Exception as exc:
            logger.info("DB not ready (attempt %d/%d): %s", attempt, max_attempts, exc)
            time.sleep(3)
    raise RuntimeError("Could not connect to PostgreSQL")


def generate_transactions(conn) -> List[Dict]:
    """Insert 100K transactions directly into PostgreSQL."""
    logger.info("Generating %d synthetic transactions...", NUM_TRANSACTIONS)
    transactions = []
    batch_size = 1000
    run_date = datetime.now(timezone.utc).date()

    with conn.cursor() as cur:
        for i in range(NUM_TRANSACTIONS):
            txn_id = str(uuid.uuid4())
            idem_key = f"datagen-{i:08d}"
            amount = generate_amount()

            # Pick payer and payee (never the same)
            payer_idx = i % len(ACCOUNT_IDS)
            payee_idx = (i + 1 + (i % 3)) % len(ACCOUNT_IDS)
            if payer_idx == payee_idx:
                payee_idx = (payee_idx + 1) % len(ACCOUNT_IDS)

            payer_id = ACCOUNT_IDS[payer_idx]
            payee_id = ACCOUNT_IDS[payee_idx]

            settled_at = datetime.now(timezone.utc) - timedelta(seconds=random.randint(0, 86400))

            cur.execute(
                """
                INSERT INTO transactions
                    (id, idempotency_key, status, amount, currency,
                     payer_account_id, payee_account_id, description, settled_at)
                VALUES (%s, %s, 'settled', %s, 'USD', %s, %s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                (txn_id, idem_key, str(amount), payer_id, payee_id,
                 f"Synthetic payment {i}", settled_at),
            )

            # Double-entry journal entries
            cur.execute(
                """
                INSERT INTO journal_entries
                    (id, transaction_id, account_id, entry_type, amount, currency)
                VALUES
                    (%s, %s, %s, 'debit',  %s, 'USD'),
                    (%s, %s, %s, 'credit', %s, 'USD')
                """,
                (
                    str(uuid.uuid4()), txn_id, payer_id, str(amount),
                    str(uuid.uuid4()), txn_id, payee_id, str(amount),
                ),
            )

            transactions.append({
                "id": txn_id,
                "idempotency_key": idem_key,
                "amount": float(amount),
                "currency": "USD",
                "settled_at": settled_at.date().isoformat(),
            })

            if (i + 1) % batch_size == 0:
                conn.commit()
                logger.info("  Inserted %d / %d transactions", i + 1, NUM_TRANSACTIONS)

        conn.commit()
    logger.info("All %d transactions inserted", NUM_TRANSACTIONS)
    return transactions


def generate_settlement_files(transactions: List[Dict]) -> None:
    """Generate Visa/Mastercard/Amex settlement files with 0.5% discrepancy rate."""
    SETTLEMENT_DIR.mkdir(parents=True, exist_ok=True)

    # Assign transactions to networks
    network_txns: Dict[str, List[Dict]] = {"visa": [], "mastercard": [], "amex": []}
    for i, txn in enumerate(transactions):
        net = ["visa", "mastercard", "amex"][i % 3]
        network_txns[net].append(txn)

    run_date = datetime.now(timezone.utc).date().isoformat()
    total_discrepancies = 0

    for network, txns in network_txns.items():
        rows = []
        disc_count = 0

        for txn in txns:
            amount = txn["amount"]
            ref = txn["idempotency_key"]

            # Inject discrepancy at ~0.5% rate
            roll = random.random()
            discrepancy_type = None
            if roll < DISCREPANCY_RATE / 2:
                # Amount mismatch
                amount = round(amount * (1 + random.choice([-1, 1]) * random.uniform(0.01, 0.05)), 2)
                discrepancy_type = "amount_mismatch"
                disc_count += 1
            elif roll < DISCREPANCY_RATE:
                # Skip this record (missing settlement)
                disc_count += 1
                continue

            if network == "visa":
                rows.append({
                    "reference_id": ref,
                    "amount": amount,
                    "currency": "USD",
                    "merchant_id": f"MERCH{random.randint(1000, 9999)}",
                    "transaction_date": txn["settled_at"],
                    "status": "settled",
                })
            elif network == "mastercard":
                rows.append({
                    "transaction_id": ref,
                    "amount": amount,
                    "currency_code": "USD",
                    "acquirer_id": f"ACQ{random.randint(100, 999)}",
                    "settlement_date": txn["settled_at"],
                    "network": "mastercard",
                })
            else:  # amex
                rows.append({
                    "ref": ref,
                    "amount": amount,
                    "currency": "USD",
                    "se_number": f"SE{random.randint(10000, 99999)}",
                    "charge_date": txn["settled_at"],
                    "plan_code": "B",
                })

        df = pd.DataFrame(rows)
        total_discrepancies += disc_count

        # Save CSV
        csv_path = SETTLEMENT_DIR / f"{network}_{run_date}.csv"
        df.to_csv(csv_path, index=False)

        # Save Parquet
        parquet_path = SETTLEMENT_DIR / f"{network}_{run_date}.parquet"
        table = pa.Table.from_pandas(df)
        pq.write_table(table, str(parquet_path), compression="snappy")

        logger.info(
            "  %s: %d records, %d discrepancies (%.3f%%) → %s",
            network, len(df), disc_count,
            100 * disc_count / len(txns) if txns else 0,
            parquet_path,
        )

    logger.info(
        "Settlement files generated. Total discrepancies: %d / %d (%.3f%%)",
        total_discrepancies, len(transactions),
        100 * total_discrepancies / len(transactions),
    )


def main():
    conn = wait_for_db()
    try:
        transactions = generate_transactions(conn)
    finally:
        conn.close()

    generate_settlement_files(transactions)
    logger.info("Data generation complete.")


if __name__ == "__main__":
    main()
