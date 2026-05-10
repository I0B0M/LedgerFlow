"""
Redis-backed idempotency layer.

Uses SETNX (SET if Not eXists) for atomic check-and-set.
A 24-hour TTL ensures keys expire and don't accumulate indefinitely.
Duplicate requests return the original transaction ID — no double charges.
"""
import json
import logging
from typing import Optional

import redis.asyncio as aioredis

logger = logging.getLogger("ledgerflow.idempotency")

IDEMPOTENCY_TTL_SECONDS = 86_400  # 24 hours


class IdempotencyStore:
    def __init__(self, redis_url: str):
        self._redis = aioredis.from_url(redis_url, decode_responses=True)

    def _key(self, idempotency_key: str) -> str:
        return f"idem:{idempotency_key}"

    async def check_and_set(self, idempotency_key: str, transaction_id: str) -> Optional[str]:
        """
        Attempt to claim idempotency_key.
        Returns None if claimed successfully (first request).
        Returns the existing transaction_id if the key was already claimed (duplicate).
        """
        redis_key = self._key(idempotency_key)
        value = json.dumps({"transaction_id": transaction_id})

        # SETNX: atomic set-if-not-exists
        set_ok = await self._redis.set(
            redis_key,
            value,
            nx=True,
            ex=IDEMPOTENCY_TTL_SECONDS,
        )
        if set_ok:
            logger.debug("Idempotency key %s claimed for txn %s", idempotency_key, transaction_id)
            return None  # first request — proceed

        # Key already exists — return existing transaction_id
        existing_raw = await self._redis.get(redis_key)
        if existing_raw:
            existing = json.loads(existing_raw)
            existing_txn_id = existing.get("transaction_id")
            logger.info(
                "Duplicate request for idempotency_key=%s, returning existing txn=%s",
                idempotency_key, existing_txn_id,
            )
            return existing_txn_id
        return None

    async def get(self, idempotency_key: str) -> Optional[str]:
        raw = await self._redis.get(self._key(idempotency_key))
        if raw:
            return json.loads(raw).get("transaction_id")
        return None

    async def close(self):
        await self._redis.aclose()
