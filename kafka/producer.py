"""
Kafka producer with LZ4 compression and exponential backoff retry.
Topics:
  - transactions.raw      — payment submitted
  - transactions.settled  — payment settled in ledger
  - reconciliation.alerts — discrepancy threshold breach
  - chargeback.events     — state transitions
"""
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict

from confluent_kafka import Producer, KafkaException

logger = logging.getLogger("ledgerflow.kafka.producer")

TOPICS = {
    "transactions_raw": "transactions.raw",
    "transactions_settled": "transactions.settled",
    "reconciliation_alerts": "reconciliation.alerts",
    "chargeback_events": "chargeback.events",
}


def _json_default(obj):
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, uuid.UUID):
        return str(obj)
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


class LedgerFlowProducer:
    def __init__(self, bootstrap_servers: str):
        self._conf = {
            "bootstrap.servers": bootstrap_servers,
            "compression.type": "lz4",
            "retries": 5,
            "retry.backoff.ms": 200,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "batch.size": 65536,
        }
        self._producer = Producer(self._conf)
        logger.info("Kafka producer initialised, brokers=%s", bootstrap_servers)

    def _delivery_report(self, err, msg):
        if err:
            logger.error("Kafka delivery failed: %s", err)
        else:
            logger.debug("Delivered to %s [%d] @ %d", msg.topic(), msg.partition(), msg.offset())

    def publish(self, topic_key: str, event: Dict[str, Any], key: str | None = None) -> None:
        topic = TOPICS.get(topic_key, topic_key)
        payload = json.dumps(event, default=_json_default).encode()
        attempts = 0
        backoff = 0.1
        while attempts < 5:
            try:
                self._producer.produce(
                    topic,
                    key=key.encode() if key else None,
                    value=payload,
                    callback=self._delivery_report,
                )
                self._producer.poll(0)
                return
            except KafkaException as exc:
                attempts += 1
                logger.warning("Kafka produce attempt %d failed: %s", attempts, exc)
                time.sleep(backoff)
                backoff = min(backoff * 2, 10.0)  # exponential backoff, cap at 10s
        raise KafkaException(f"Failed to publish to {topic} after 5 attempts")

    def flush(self, timeout: float = 10.0) -> None:
        self._producer.flush(timeout)

    def close(self):
        self.flush()


def publish_payment_event(producer: LedgerFlowProducer, txn_id: str, payload: dict) -> None:
    producer.publish("transactions_raw", {"event_type": "payment_submitted", **payload}, key=txn_id)


def publish_settled_event(producer: LedgerFlowProducer, txn_id: str, payload: dict) -> None:
    producer.publish(
        "transactions_settled",
        {"event_type": "payment_settled", **payload},
        key=txn_id,
    )


def publish_chargeback_event(
    producer: LedgerFlowProducer,
    chargeback_id: str,
    from_state: str | None,
    to_state: str,
    payload: dict,
) -> None:
    producer.publish(
        "chargeback_events",
        {
            "event_type": "chargeback_transition",
            "from_state": from_state,
            "to_state": to_state,
            **payload,
        },
        key=chargeback_id,
    )


def publish_reconciliation_alert(
    producer: LedgerFlowProducer,
    run_id: str,
    network: str,
    miss_rate: float,
    discrepancy_count: int,
) -> None:
    producer.publish(
        "reconciliation_alerts",
        {
            "event_type": "reconciliation_alert",
            "run_id": run_id,
            "network": network,
            "miss_rate": miss_rate,
            "discrepancy_count": discrepancy_count,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
        key=run_id,
    )
