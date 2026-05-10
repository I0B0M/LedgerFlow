"""
Pytest configuration and fixtures for LedgerFlow tests.
Uses SQLite in-memory + fakeredis for fast, isolated unit tests.
"""
import asyncio
import sys
import os
import uuid
from pathlib import Path
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy import text

# Ensure project root is on PYTHONPATH
sys.path.insert(0, str(Path(__file__).parent.parent))

# Override settings before importing app
os.environ.setdefault("POSTGRES_HOST", "localhost")
os.environ.setdefault("POSTGRES_PORT", "5432")
os.environ.setdefault("POSTGRES_DB", "ledgerflow_test")
os.environ.setdefault("POSTGRES_USER", "ledger")
os.environ.setdefault("POSTGRES_PASSWORD", "ledgerpass")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/1")
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
os.environ.setdefault("JWT_SECRET", "test-secret-key")
os.environ.setdefault("MAILGUN_API_KEY", "dummy-key")

from api.database import Base
from api.models.orm import Account

# SQLite async URL for in-memory tests
TEST_DB_URL = "sqlite+aiosqlite:///:memory:"


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def test_engine():
    engine = create_async_engine(TEST_DB_URL, echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def db(test_engine):
    """Provide a clean DB session per test, rolled back after."""
    async_session = async_sessionmaker(
        test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    async with async_session() as session:
        yield session
        await session.rollback()


@pytest_asyncio.fixture
async def seeded_accounts(db):
    """Insert the 10 seed accounts used in init.sql."""
    account_ids = [
        ("00000000-0000-0000-0000-000000000001", "System Revenue Account",   "revenue"),
        ("00000000-0000-0000-0000-000000000002", "System Liability Account", "liability"),
        ("00000000-0000-0000-0000-000000000003", "Alice Anderson",           "asset"),
        ("00000000-0000-0000-0000-000000000004", "Bob Baker",                "asset"),
        ("00000000-0000-0000-0000-000000000005", "Carol Chen",               "asset"),
    ]
    accounts = []
    for acc_id, name, acc_type in account_ids:
        acc = Account(id=uuid.UUID(acc_id), name=name, type=acc_type, currency="USD")
        db.add(acc)
        accounts.append(acc)
    await db.flush()
    return accounts


@pytest.fixture
def mock_redis():
    """In-memory fakeredis replacement."""
    import fakeredis.aioredis
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


@pytest.fixture
def mock_kafka_producer():
    producer = MagicMock()
    producer.publish = MagicMock()
    producer.flush = MagicMock()
    return producer


@pytest_asyncio.fixture
async def api_client(test_engine, mock_redis, mock_kafka_producer):
    """HTTP test client with mocked DB, Redis, and Kafka."""
    from api.main import app
    from api.database import get_db
    from api.dependencies import get_idempotency_store, get_kafka_producer
    from ledger.idempotency import IdempotencyStore

    async_session = async_sessionmaker(
        test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async def override_db():
        async with async_session() as session:
            yield session

    idem_store = IdempotencyStore.__new__(IdempotencyStore)
    idem_store._redis = mock_redis

    app.dependency_overrides[get_db] = override_db
    app.dependency_overrides[get_idempotency_store] = lambda: idem_store
    app.dependency_overrides[get_kafka_producer] = lambda: mock_kafka_producer

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        yield client

    app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def auth_headers(api_client):
    """Get a valid JWT Bearer token."""
    resp = await api_client.post(
        "/auth/token",
        json={"username": "admin", "password": "ledgerflow123"},
    )
    assert resp.status_code == 200
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


@pytest_asyncio.fixture
async def api_client_with_accounts(api_client, test_engine, auth_headers):
    """API client with seeded accounts in DB."""
    async_session = async_sessionmaker(test_engine, class_=AsyncSession, expire_on_commit=False)
    async with async_session() as session:
        for acc_id, name, acc_type in [
            ("00000000-0000-0000-0000-000000000003", "Alice Anderson", "asset"),
            ("00000000-0000-0000-0000-000000000004", "Bob Baker",      "asset"),
        ]:
            try:
                acc = Account(id=uuid.UUID(acc_id), name=name, type=acc_type, currency="USD")
                session.add(acc)
                await session.flush()
            except Exception:
                await session.rollback()
        await session.commit()
    return api_client, auth_headers
