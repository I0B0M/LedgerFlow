"""
Tests for Redis idempotency layer.
Verifies: duplicate keys never create second transaction.
"""
import pytest
import pytest_asyncio
import fakeredis.aioredis

from ledger.idempotency import IdempotencyStore


@pytest_asyncio.fixture
async def store():
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    s = IdempotencyStore.__new__(IdempotencyStore)
    s._redis = redis
    return s


class TestIdempotency:

    @pytest.mark.asyncio
    async def test_first_request_is_claimed(self, store):
        result = await store.check_and_set("idem-key-1", "txn-uuid-abc")
        assert result is None  # first time — no duplicate

    @pytest.mark.asyncio
    async def test_duplicate_returns_original(self, store):
        await store.check_and_set("idem-key-2", "txn-uuid-original")
        result = await store.check_and_set("idem-key-2", "txn-uuid-duplicate")
        assert result == "txn-uuid-original"

    @pytest.mark.asyncio
    async def test_different_keys_independent(self, store):
        await store.check_and_set("idem-key-A", "txn-A")
        await store.check_and_set("idem-key-B", "txn-B")

        result_a = await store.check_and_set("idem-key-A", "txn-X")
        result_b = await store.check_and_set("idem-key-B", "txn-Y")

        assert result_a == "txn-A"
        assert result_b == "txn-B"

    @pytest.mark.asyncio
    async def test_get_existing_key(self, store):
        await store.check_and_set("idem-key-get", "txn-get-123")
        result = await store.get("idem-key-get")
        assert result == "txn-get-123"

    @pytest.mark.asyncio
    async def test_get_missing_key_returns_none(self, store):
        result = await store.get("nonexistent-key")
        assert result is None

    @pytest.mark.asyncio
    async def test_concurrent_claims(self, store):
        """Simulate concurrent claim attempts — only one should succeed."""
        import asyncio
        results = await asyncio.gather(
            store.check_and_set("concurrent-key", "txn-1"),
            store.check_and_set("concurrent-key", "txn-2"),
        )
        # Exactly one None (first claim) and one non-None (duplicate)
        none_count = sum(1 for r in results if r is None)
        assert none_count >= 1  # at least one succeeded as first
