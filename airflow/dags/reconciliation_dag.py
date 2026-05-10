"""
Nightly reconciliation DAG.

Ingests Parquet-format settlement files from three simulated card networks
(Visa, Mastercard, Amex), matches against the internal ledger, and flags
discrepancies. Sends alert if miss rate exceeds threshold.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, date, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger("ledgerflow.dag.reconciliation")

SETTLEMENT_BASE = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "/opt/airflow/dags")).parent / "settlement_files"
NETWORKS = ["visa", "mastercard", "amex"]
ALERT_THRESHOLD = float(os.environ.get("RECON_ALERT_THRESHOLD", "0.005"))

DEFAULT_ARGS = {
    "owner": "ledgerflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def _get_db_conn():
    import psycopg2
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def run_recon_for_network(network: str, run_date_str: str, **context):
    """
    Core reconciliation logic: parse settlement file, match against ledger,
    persist discrepancies, send alert if threshold breached.
    """
    import uuid
    import pandas as pd
    import pyarrow.parquet as pq
    from decimal import Decimal
    from datetime import timezone

    run_date = date.fromisoformat(run_date_str)
    run_dt = datetime.combine(run_date, datetime.min.time()).replace(tzinfo=timezone.utc)

    # Find settlement file (prefer parquet, fall back to csv)
    parquet_path = SETTLEMENT_BASE / f"{network}_{run_date_str}.parquet"
    csv_path = SETTLEMENT_BASE / f"{network}_{run_date_str}.csv"

    if parquet_path.exists():
        df = pq.read_table(str(parquet_path)).to_pandas()
        logger.info("Loaded %d records from %s", len(df), parquet_path)
    elif csv_path.exists():
        df = pd.read_csv(str(csv_path))
        logger.info("Loaded %d records from %s", len(df), csv_path)
    else:
        logger.warning("No settlement file found for %s on %s — skipping", network, run_date_str)
        return

    df.columns = [c.lower().strip().replace(" ", "_") for c in df.columns]

    conn = _get_db_conn()
    run_id = str(uuid.uuid4())

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO reconciliation_runs
                    (id, network, run_date, status, started_at, metadata)
                VALUES (%s, %s, %s, 'running', NOW(), '{}')
                """,
                (run_id, network, run_dt),
            )
            conn.commit()

            # Load internal transactions
            cur.execute(
                """
                SELECT id::text, idempotency_key, amount::float
                FROM transactions
                WHERE DATE(settled_at AT TIME ZONE 'UTC') = %s
                  AND status = 'settled'
                """,
                (run_date,),
            )
            internal_rows = cur.fetchall()
            internal_map = {row[1]: {"id": row[0], "amount": row[2]} for row in internal_rows}
            internal_seen: set[str] = set()

            discrepancies = []
            matched = 0
            total_volume = 0.0
            tolerance = 0.01

            for _, row in df.iterrows():
                ext_ref = str(row.get("reference_id") or row.get("transaction_id") or row.get("ref", ""))
                ext_amount = float(row.get("amount", 0))
                total_volume += ext_amount

                internal = internal_map.get(ext_ref)
                if internal is None:
                    discrepancies.append((
                        str(uuid.uuid4()), run_id, None, ext_ref,
                        "missing_internal", None, ext_amount, ext_amount,
                        f"Not in internal ledger",
                    ))
                else:
                    int_amount = internal["amount"]
                    delta = abs(int_amount - ext_amount)
                    internal_seen.add(ext_ref)
                    if delta > tolerance:
                        discrepancies.append((
                            str(uuid.uuid4()), run_id, internal["id"], ext_ref,
                            "amount_mismatch", int_amount, ext_amount, delta,
                            f"internal={int_amount} external={ext_amount}",
                        ))
                    else:
                        matched += 1

            for idem, internal in internal_map.items():
                if idem not in internal_seen:
                    discrepancies.append((
                        str(uuid.uuid4()), run_id, internal["id"], idem,
                        "missing_settlement", internal["amount"], None, internal["amount"],
                        "Not found in settlement file",
                    ))

            total = len(df)
            match_rate = matched / total if total > 0 else 1.0

            # Persist discrepancies
            if discrepancies:
                cur.executemany(
                    """
                    INSERT INTO reconciliation_discrepancies
                        (id, run_id, transaction_id, external_ref,
                         discrepancy_type, internal_amount, external_amount, delta, notes)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    discrepancies,
                )

            cur.execute(
                """
                UPDATE reconciliation_runs
                SET total_records = %s, matched_records = %s, discrepancy_count = %s,
                    total_volume = %s, match_rate = %s, status = 'completed', completed_at = NOW()
                WHERE id = %s
                """,
                (total, matched, len(discrepancies), total_volume, match_rate, run_id),
            )
            conn.commit()

        logger.info(
            "Recon complete: network=%s total=%d matched=%d discrepancies=%d match_rate=%.6f",
            network, total, matched, len(discrepancies), match_rate,
        )

        # Send alert if miss rate exceeds threshold
        miss_rate = 1.0 - match_rate
        if miss_rate > ALERT_THRESHOLD:
            logger.warning(
                "ALERT: %s miss rate %.4f%% exceeds threshold %.4f%%",
                network, miss_rate * 100, ALERT_THRESHOLD * 100,
            )

    finally:
        conn.close()


with DAG(
    dag_id="reconciliation_nightly",
    description="Nightly reconciliation against Visa/Mastercard/Amex settlement files",
    schedule="0 2 * * *",  # 2am UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["reconciliation", "fintech"],
    max_active_runs=1,
) as dag:

    run_date = "{{ ds }}"

    visa_task = PythonOperator(
        task_id="reconcile_visa",
        python_callable=run_recon_for_network,
        op_kwargs={"network": "visa", "run_date_str": run_date},
    )

    mc_task = PythonOperator(
        task_id="reconcile_mastercard",
        python_callable=run_recon_for_network,
        op_kwargs={"network": "mastercard", "run_date_str": run_date},
    )

    amex_task = PythonOperator(
        task_id="reconcile_amex",
        python_callable=run_recon_for_network,
        op_kwargs={"network": "amex", "run_date_str": run_date},
    )

    # Run all three networks in parallel
    [visa_task, mc_task, amex_task]
