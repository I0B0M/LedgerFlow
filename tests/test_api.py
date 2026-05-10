"""
API endpoint tests.
Verifies HTTP status codes, response schemas, and auth enforcement.
"""
import uuid
import pytest
import pytest_asyncio
from decimal import Decimal
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from api.models.orm import Account


PAYER_ID = "00000000-0000-0000-0000-000000000003"
PAYEE_ID = "00000000-0000-0000-0000-000000000004"


@pytest_asyncio.fixture(autouse=True)
async def seed_accounts(api_client, test_engine):
    """Ensure test accounts exist before each test."""
    session_factory = async_sessionmaker(test_engine, class_=AsyncSession, expire_on_commit=False)
    async with session_factory() as session:
        for acc_id, name, acc_type in [
            (PAYER_ID, "Alice Anderson", "asset"),
            (PAYEE_ID, "Bob Baker", "asset"),
        ]:
            try:
                acc = Account(id=uuid.UUID(acc_id), name=name, type=acc_type, currency="USD")
                session.add(acc)
                await session.flush()
            except Exception:
                await session.rollback()
                return
        await session.commit()


class TestAuthEndpoint:

    @pytest.mark.asyncio
    async def test_login_success(self, api_client):
        resp = await api_client.post(
            "/auth/token",
            json={"username": "admin", "password": "ledgerflow123"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "access_token" in data
        assert data["token_type"] == "bearer"

    @pytest.mark.asyncio
    async def test_login_wrong_password(self, api_client):
        resp = await api_client.post(
            "/auth/token",
            json={"username": "admin", "password": "wrong"},
        )
        assert resp.status_code == 401

    @pytest.mark.asyncio
    async def test_login_unknown_user(self, api_client):
        resp = await api_client.post(
            "/auth/token",
            json={"username": "hacker", "password": "nope"},
        )
        assert resp.status_code == 401


class TestPaymentEndpoints:

    @pytest.mark.asyncio
    async def test_create_payment_201(self, api_client, auth_headers):
        resp = await api_client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": PAYER_ID,
                "payee_account_id": PAYEE_ID,
                "amount": "150.00",
                "currency": "USD",
            },
            headers=auth_headers,
        )
        assert resp.status_code == 201
        data = resp.json()
        assert data["status"] == "settled"
        assert "id" in data
        assert len(data["journal_entries"]) == 2

    @pytest.mark.asyncio
    async def test_create_payment_idempotent(self, api_client, auth_headers):
        """Same idempotency_key returns same response, not a duplicate transaction."""
        idem_key = str(uuid.uuid4())
        payload = {
            "idempotency_key": idem_key,
            "payer_account_id": PAYER_ID,
            "payee_account_id": PAYEE_ID,
            "amount": "99.99",
        }
        resp1 = await api_client.post("/payments", json=payload, headers=auth_headers)
        resp2 = await api_client.post("/payments", json=payload, headers=auth_headers)
        assert resp1.status_code == 201
        assert resp2.status_code == 201
        assert resp1.json()["id"] == resp2.json()["id"]

    @pytest.mark.asyncio
    async def test_create_payment_requires_auth(self, api_client):
        resp = await api_client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": PAYER_ID,
                "payee_account_id": PAYEE_ID,
                "amount": "10.00",
            },
        )
        assert resp.status_code == 403  # No auth header

    @pytest.mark.asyncio
    async def test_get_payment_by_id(self, api_client, auth_headers):
        create_resp = await api_client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": PAYER_ID,
                "payee_account_id": PAYEE_ID,
                "amount": "25.00",
            },
            headers=auth_headers,
        )
        payment_id = create_resp.json()["id"]
        get_resp = await api_client.get(f"/payments/{payment_id}", headers=auth_headers)
        assert get_resp.status_code == 200
        assert get_resp.json()["id"] == payment_id

    @pytest.mark.asyncio
    async def test_get_payment_not_found(self, api_client, auth_headers):
        resp = await api_client.get(f"/payments/{uuid.uuid4()}", headers=auth_headers)
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_payment_negative_amount_rejected(self, api_client, auth_headers):
        resp = await api_client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": PAYER_ID,
                "payee_account_id": PAYEE_ID,
                "amount": "-50.00",
            },
            headers=auth_headers,
        )
        assert resp.status_code == 422

    @pytest.mark.asyncio
    async def test_payment_journal_entries_balanced(self, api_client, auth_headers):
        resp = await api_client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": PAYER_ID,
                "payee_account_id": PAYEE_ID,
                "amount": "333.33",
            },
            headers=auth_headers,
        )
        entries = resp.json()["journal_entries"]
        debit_sum = sum(float(e["amount"]) for e in entries if e["entry_type"] == "debit")
        credit_sum = sum(float(e["amount"]) for e in entries if e["entry_type"] == "credit")
        assert abs(debit_sum - credit_sum) < 0.001


class TestAccountEndpoints:

    @pytest.mark.asyncio
    async def test_get_balance_200(self, api_client, auth_headers):
        # First create a payment to get some journal entries
        await api_client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": PAYER_ID,
                "payee_account_id": PAYEE_ID,
                "amount": "50.00",
            },
            headers=auth_headers,
        )
        resp = await api_client.get(f"/accounts/{PAYEE_ID}/balance", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert "balance" in data
        assert "total_credits" in data
        assert "total_debits" in data

    @pytest.mark.asyncio
    async def test_get_balance_not_found(self, api_client, auth_headers):
        resp = await api_client.get(f"/accounts/{uuid.uuid4()}/balance", headers=auth_headers)
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_get_balance_requires_auth(self, api_client):
        resp = await api_client.get(f"/accounts/{PAYER_ID}/balance")
        assert resp.status_code == 403


class TestChargebackEndpoints:

    @pytest_asyncio.fixture
    async def settled_payment_id(self, api_client, auth_headers):
        resp = await api_client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": PAYER_ID,
                "payee_account_id": PAYEE_ID,
                "amount": "200.00",
            },
            headers=auth_headers,
        )
        return resp.json()["id"]

    @pytest.mark.asyncio
    async def test_initiate_chargeback_201(self, api_client, auth_headers, settled_payment_id):
        resp = await api_client.post(
            "/chargebacks",
            json={
                "transaction_id": settled_payment_id,
                "reason": "Unauthorized transaction",
                "amount": "200.00",
            },
            headers=auth_headers,
        )
        assert resp.status_code == 201
        data = resp.json()
        assert data["state"] == "initiated"

    @pytest.mark.asyncio
    async def test_transition_chargeback_state(self, api_client, auth_headers, settled_payment_id):
        # Create chargeback
        cb_resp = await api_client.post(
            "/chargebacks",
            json={
                "transaction_id": settled_payment_id,
                "reason": "Fraud",
                "amount": "200.00",
            },
            headers=auth_headers,
        )
        cb_id = cb_resp.json()["id"]

        # Transition to disputed
        resp = await api_client.patch(
            f"/chargebacks/{cb_id}/state",
            json={"to_state": "disputed"},
            headers=auth_headers,
        )
        assert resp.status_code == 200
        assert resp.json()["state"] == "disputed"

    @pytest.mark.asyncio
    async def test_invalid_chargeback_transition_422(self, api_client, auth_headers, settled_payment_id):
        cb_resp = await api_client.post(
            "/chargebacks",
            json={
                "transaction_id": settled_payment_id,
                "reason": "Fraud",
                "amount": "200.00",
            },
            headers=auth_headers,
        )
        cb_id = cb_resp.json()["id"]

        # Invalid: initiated → resolved_won (skipping disputed)
        resp = await api_client.patch(
            f"/chargebacks/{cb_id}/state",
            json={"to_state": "resolved_won"},
            headers=auth_headers,
        )
        assert resp.status_code == 422


class TestReconciliationEndpoints:

    @pytest.mark.asyncio
    async def test_list_runs_200(self, api_client, auth_headers):
        resp = await api_client.get("/reconciliation/runs", headers=auth_headers)
        assert resp.status_code == 200
        assert isinstance(resp.json(), list)

    @pytest.mark.asyncio
    async def test_get_run_not_found(self, api_client, auth_headers):
        resp = await api_client.get(f"/reconciliation/runs/{uuid.uuid4()}", headers=auth_headers)
        assert resp.status_code == 404


class TestHealthEndpoint:

    @pytest.mark.asyncio
    async def test_health_returns_200_or_503(self, api_client):
        resp = await api_client.get("/health")
        assert resp.status_code in (200, 503)
        data = resp.json()
        assert "status" in data
        assert "checks" in data
