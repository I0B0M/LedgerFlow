import uuid
import logging
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, status, Header
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from api.database import get_db
from api.middleware.auth import require_auth
from api.schemas.schemas import PaymentRequest, PaymentResponse
from api.models.orm import Transaction, JournalEntry
from ledger.engine import post_transaction, LedgerError
from ledger.idempotency import IdempotencyStore
from kafka.producer import LedgerFlowProducer, publish_payment_event, publish_settled_event
from api.dependencies import get_idempotency_store, get_kafka_producer
from api.metrics import (
    payment_counter, payment_latency, PAYMENT_IN_FLIGHT
)
import time

logger = logging.getLogger("ledgerflow.routes.payments")
router = APIRouter(prefix="/payments", tags=["Payments"])


@router.post(
    "",
    response_model=PaymentResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Submit a payment",
    description="Creates a double-entry ledger transaction. Idempotent via idempotency_key.",
)
async def create_payment(
    payload: PaymentRequest,
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
    idem_store: IdempotencyStore = Depends(get_idempotency_store),
    producer: LedgerFlowProducer = Depends(get_kafka_producer),
):
    start = time.perf_counter()
    PAYMENT_IN_FLIGHT.inc()
    try:
        # Check idempotency
        existing_txn_id = await idem_store.get(payload.idempotency_key)
        if existing_txn_id:
            result = await db.execute(
                select(Transaction)
                .options(selectinload(Transaction.entries))
                .where(Transaction.id == uuid.UUID(existing_txn_id))
            )
            txn = result.scalar_one_or_none()
            if txn:
                return _to_response(txn)

        # Post to ledger (creates both journal entries atomically)
        txn = await post_transaction(
            db=db,
            idempotency_key=payload.idempotency_key,
            payer_account_id=payload.payer_account_id,
            payee_account_id=payload.payee_account_id,
            amount=payload.amount,
            currency=payload.currency,
            description=payload.description,
            metadata=payload.metadata,
        )
        await db.commit()

        # Claim idempotency key after successful commit
        await idem_store.check_and_set(payload.idempotency_key, str(txn.id))

        # Publish to Kafka (fire-and-forget, do not fail the payment if Kafka is down)
        try:
            event_payload = {
                "id": str(txn.id),
                "idempotency_key": txn.idempotency_key,
                "amount": txn.amount,
                "currency": txn.currency,
                "payer_account_id": str(txn.payer_account_id),
                "payee_account_id": str(txn.payee_account_id),
                "status": txn.status,
            }
            publish_payment_event(producer, str(txn.id), event_payload)
            publish_settled_event(producer, str(txn.id), event_payload)
        except Exception as kafka_exc:
            logger.warning("Kafka publish failed (payment already persisted): %s", kafka_exc)

        # Reload with entries for response
        await db.refresh(txn)
        result = await db.execute(
            select(Transaction)
            .options(selectinload(Transaction.entries))
            .where(Transaction.id == txn.id)
        )
        txn = result.scalar_one()

        latency_ms = (time.perf_counter() - start) * 1000
        payment_counter.labels(status="success", currency=payload.currency).inc()
        payment_latency.observe(latency_ms / 1000)
        return _to_response(txn)

    except LedgerError as exc:
        await db.rollback()
        payment_counter.labels(status="error", currency=payload.currency).inc()
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))
    except Exception as exc:
        await db.rollback()
        payment_counter.labels(status="error", currency="unknown").inc()
        logger.exception("Unexpected error in create_payment: %s", exc)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal error")
    finally:
        PAYMENT_IN_FLIGHT.dec()


@router.get(
    "/{payment_id}",
    response_model=PaymentResponse,
    summary="Get payment by ID",
)
async def get_payment(
    payment_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
):
    result = await db.execute(
        select(Transaction)
        .options(selectinload(Transaction.entries))
        .where(Transaction.id == payment_id)
    )
    txn = result.scalar_one_or_none()
    if txn is None:
        raise HTTPException(status_code=404, detail="Payment not found")
    return _to_response(txn)


def _to_response(txn: Transaction) -> PaymentResponse:
    return PaymentResponse(
        id=txn.id,
        idempotency_key=txn.idempotency_key,
        status=txn.status,
        amount=txn.amount,
        currency=txn.currency,
        payer_account_id=txn.payer_account_id,
        payee_account_id=txn.payee_account_id,
        description=txn.description,
        metadata=txn.metadata_ or {},
        created_at=txn.created_at,
        settled_at=txn.settled_at,
        journal_entries=[
            {
                "id": e.id,
                "transaction_id": e.transaction_id,
                "account_id": e.account_id,
                "entry_type": e.entry_type,
                "amount": e.amount,
                "currency": e.currency,
                "created_at": e.created_at,
                "memo": e.memo,
            }
            for e in (txn.entries or [])
        ],
    )
