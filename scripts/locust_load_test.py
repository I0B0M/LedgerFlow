"""
LedgerFlow Locust load test.

Simulates concurrent payment submissions against the FastAPI backend.
Targets: sub-5ms PostgreSQL write latency, <200ms API p99.

Run headless:
  locust -f locust_load_test.py --headless -u 50 -r 10 -t 30s \
         --host http://ledgerflow-api:8000
"""
from __future__ import annotations

import random
import uuid
from locust import HttpUser, task, between, events


ACCOUNT_IDS = [
    "00000000-0000-0000-0000-000000000003",
    "00000000-0000-0000-0000-000000000004",
    "00000000-0000-0000-0000-000000000005",
    "00000000-0000-0000-0000-000000000006",
    "00000000-0000-0000-0000-000000000007",
    "00000000-0000-0000-0000-000000000008",
    "00000000-0000-0000-0000-000000000009",
    "00000000-0000-0000-0000-000000000010",
]

_token: str | None = None


def get_token(client) -> str:
    global _token
    if _token is None:
        resp = client.post(
            "/auth/token",
            json={"username": "admin", "password": "ledgerflow123"},
            name="/auth/token",
        )
        _token = resp.json()["access_token"]
    return _token


class PaymentUser(HttpUser):
    wait_time = between(0.01, 0.1)

    def on_start(self):
        self.token = get_token(self.client)
        self.headers = {"Authorization": f"Bearer {self.token}"}

    @task(10)
    def submit_payment(self):
        payer_idx = random.randint(0, len(ACCOUNT_IDS) - 1)
        payee_idx = (payer_idx + 1 + random.randint(0, len(ACCOUNT_IDS) - 2)) % len(ACCOUNT_IDS)
        amount = round(random.uniform(1.0, 500.0), 2)

        self.client.post(
            "/payments",
            json={
                "idempotency_key": str(uuid.uuid4()),
                "payer_account_id": ACCOUNT_IDS[payer_idx],
                "payee_account_id": ACCOUNT_IDS[payee_idx],
                "amount": amount,
                "currency": "USD",
                "description": "Load test payment",
            },
            headers=self.headers,
            name="/payments [POST]",
        )

    @task(3)
    def get_balance(self):
        account_id = random.choice(ACCOUNT_IDS)
        self.client.get(
            f"/accounts/{account_id}/balance",
            headers=self.headers,
            name="/accounts/{id}/balance",
        )

    @task(1)
    def health_check(self):
        self.client.get("/health", name="/health")
