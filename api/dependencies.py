"""
FastAPI dependency providers for shared singletons.
"""
from functools import lru_cache
from api.config import get_settings
from ledger.idempotency import IdempotencyStore
from kafka.producer import LedgerFlowProducer

_settings = get_settings()
_idempotency_store: IdempotencyStore | None = None
_kafka_producer: LedgerFlowProducer | None = None


def get_idempotency_store() -> IdempotencyStore:
    global _idempotency_store
    if _idempotency_store is None:
        _idempotency_store = IdempotencyStore(_settings.redis_url)
    return _idempotency_store


def get_kafka_producer() -> LedgerFlowProducer:
    global _kafka_producer
    if _kafka_producer is None:
        _kafka_producer = LedgerFlowProducer(_settings.kafka_bootstrap_servers)
    return _kafka_producer
