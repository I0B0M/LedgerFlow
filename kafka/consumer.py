"""
Kafka consumer: reads transactions.raw, updates ledger state.
Runs as a standalone process in ledgerflow-worker container.
"""
import json
import logging
import os
import signal
import sys
import time
from decimal import Decimal

import psycopg2
from confluent_kafka import Consumer, KafkaError, KafkaException

logger = logging.getLogger("ledgerflow.kafka.consumer")
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format='{"time":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)

POSTGRES_DSN = (
    f"host={os.environ['POSTGRES_HOST']} "
    f"port={os.environ['POSTGRES_PORT']} "
    f"dbname={os.environ['POSTGRES_DB']} "
    f"user={os.environ['POSTGRES_USER']} "
    f"password={os.environ['POSTGRES_PASSWORD']}"
)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

_running = True


def shutdown(signum, frame):
    global _running
    logger.info("Received signal %d, shutting down consumer", signum)
    _running = False


signal.signal(signal.SIGTERM, shutdown)
signal.signal(signal.SIGINT, shutdown)


def get_db_conn():
    return psycopg2.connect(POSTGRES_DSN)


def handle_payment_submitted(conn, event: dict) -> None:
    txn_id = event.get("id") or event.get("transaction_id")
    if not txn_id:
        logger.warning("payment_submitted event missing id: %s", event)
        return

    with conn.cursor() as cur:
        cur.execute(
            "UPDATE transactions SET status = 'processing' WHERE id = %s AND status = 'pending'",
            (txn_id,),
        )
        logger.info(
            '{"event":"consumer_processed","txn_id":"%s","rows_updated":%d}',
            txn_id, cur.rowcount,
        )
    conn.commit()


def run_consumer():
    conf = {
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "ledgerflow-worker",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 300_000,
        "session.timeout.ms": 30_000,
    }
    consumer = Consumer(conf)
    consumer.subscribe(["transactions.raw"])
    logger.info("Kafka consumer started, subscribing to transactions.raw")

    # Wait for broker availability
    for attempt in range(10):
        try:
            metadata = consumer.list_topics(timeout=5)
            if metadata:
                break
        except KafkaException:
            logger.info("Waiting for Kafka broker... attempt %d", attempt + 1)
            time.sleep(3)

    conn = None
    for attempt in range(10):
        try:
            conn = get_db_conn()
            break
        except Exception as exc:
            logger.warning("DB connect attempt %d failed: %s", attempt + 1, exc)
            time.sleep(3)
    if conn is None:
        logger.error("Could not connect to PostgreSQL, exiting")
        sys.exit(1)

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Consumer error: %s", msg.error())
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
                event_type = event.get("event_type", "")
                if event_type == "payment_submitted":
                    handle_payment_submitted(conn, event)
                consumer.commit(msg)
            except Exception as exc:
                logger.exception("Error processing message: %s", exc)
    finally:
        consumer.close()
        if conn:
            conn.close()
        logger.info("Consumer shut down cleanly")


if __name__ == "__main__":
    run_consumer()
