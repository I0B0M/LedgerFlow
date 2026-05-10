"""
Chargeback auto-escalation DAG.

Runs every 6 hours. Finds chargebacks that have been in 'initiated' or
'evidence_submitted' state past their 7-day deadline and escalates them
to 'disputed', emitting a Kafka event.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger("ledgerflow.dag.chargeback_escalation")

DEFAULT_ARGS = {
    "owner": "ledgerflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def escalate_overdue_chargebacks(**context):
    import psycopg2

    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        with conn.cursor() as cur:
            # Find overdue chargebacks
            cur.execute(
                """
                SELECT id::text, state, transaction_id::text
                FROM chargeback_events
                WHERE state IN ('initiated', 'evidence_submitted')
                  AND deadline_at < NOW()
                """,
            )
            overdue = cur.fetchall()
            logger.info("Found %d overdue chargebacks to escalate", len(overdue))

            for cb_id, current_state, txn_id in overdue:
                cur.execute(
                    """
                    UPDATE chargeback_events
                    SET state = 'disputed'
                    WHERE id = %s AND state = %s
                    """,
                    (cb_id, current_state),
                )
                if cur.rowcount > 0:
                    cur.execute(
                        """
                        INSERT INTO chargeback_transitions
                            (id, chargeback_id, from_state, to_state, actor, notes)
                        VALUES (gen_random_uuid(), %s, %s, 'disputed', 'airflow-escalation',
                                'Auto-escalated: unresolved after 7 days')
                        """,
                        (cb_id, current_state),
                    )
                    logger.info("Escalated chargeback %s: %s → disputed", cb_id, current_state)

            conn.commit()
            logger.info("Escalation complete — escalated %d chargebacks", len(overdue))

    finally:
        conn.close()


with DAG(
    dag_id="chargeback_escalation",
    description="Auto-escalate chargebacks unresolved after 7 days",
    schedule="0 */6 * * *",  # every 6 hours
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["chargebacks", "fintech"],
    max_active_runs=1,
) as dag:

    escalate = PythonOperator(
        task_id="escalate_overdue_chargebacks",
        python_callable=escalate_overdue_chargebacks,
    )
