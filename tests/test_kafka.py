"""
Tests for Kafka producer event publishing.
Uses a mock producer to verify correct events are published.
"""
from unittest.mock import MagicMock, call, patch
import pytest

from kafka.producer import (
    LedgerFlowProducer,
    publish_payment_event,
    publish_settled_event,
    publish_chargeback_event,
    publish_reconciliation_alert,
    TOPICS,
)


@pytest.fixture
def mock_producer():
    producer = LedgerFlowProducer.__new__(LedgerFlowProducer)
    producer._producer = MagicMock()
    return producer


class TestKafkaProducer:

    def test_publish_payment_event_correct_topic(self, mock_producer):
        mock_producer._producer.produce = MagicMock()
        mock_producer._producer.poll = MagicMock()

        publish_payment_event(mock_producer, "txn-123", {"id": "txn-123", "amount": "100.00"})

        call_args = mock_producer._producer.produce.call_args
        assert call_args[0][0] == TOPICS["transactions_raw"]

    def test_publish_settled_event_correct_topic(self, mock_producer):
        mock_producer._producer.produce = MagicMock()
        mock_producer._producer.poll = MagicMock()

        publish_settled_event(mock_producer, "txn-456", {"id": "txn-456", "amount": "50.00"})

        call_args = mock_producer._producer.produce.call_args
        assert call_args[0][0] == TOPICS["transactions_settled"]

    def test_publish_chargeback_event_correct_topic(self, mock_producer):
        mock_producer._producer.produce = MagicMock()
        mock_producer._producer.poll = MagicMock()

        publish_chargeback_event(
            mock_producer, "cb-789", "initiated", "disputed",
            {"chargeback_id": "cb-789"}
        )

        call_args = mock_producer._producer.produce.call_args
        assert call_args[0][0] == TOPICS["chargeback_events"]

    def test_publish_reconciliation_alert_correct_topic(self, mock_producer):
        mock_producer._producer.produce = MagicMock()
        mock_producer._producer.poll = MagicMock()

        publish_reconciliation_alert(mock_producer, "run-001", "visa", 0.95, 5)

        call_args = mock_producer._producer.produce.call_args
        assert call_args[0][0] == TOPICS["reconciliation_alerts"]

    def test_event_payload_serialized_correctly(self, mock_producer):
        import json
        mock_producer._producer.produce = MagicMock()
        mock_producer._producer.poll = MagicMock()

        publish_payment_event(
            mock_producer,
            "txn-abc",
            {"id": "txn-abc", "event_type": "payment_submitted", "amount": "999.99"},
        )

        call_kwargs = mock_producer._producer.produce.call_args
        payload_bytes = call_kwargs[1].get("value") or call_kwargs[0][2] if len(call_kwargs[0]) > 2 else call_kwargs[1]["value"]
        # Get value kwarg
        produce_call = mock_producer._producer.produce.call_args
        value = produce_call[1].get("value") or (produce_call[0][2] if len(produce_call[0]) > 2 else None)
        if value is None:
            # Try positional
            all_args = list(produce_call[0]) + list(produce_call[1].values())
            value = next((a for a in all_args if isinstance(a, bytes)), None)
        assert value is not None
        decoded = json.loads(value.decode())
        assert decoded["id"] == "txn-abc"

    def test_topics_defined(self):
        assert "transactions_raw" in TOPICS
        assert "transactions_settled" in TOPICS
        assert "reconciliation_alerts" in TOPICS
        assert "chargeback_events" in TOPICS

    def test_flush_called_on_close(self, mock_producer):
        mock_producer._producer.flush = MagicMock()
        mock_producer.close()
        mock_producer._producer.flush.assert_called_once()
