import uuid
import logging
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from api.database import get_db
from api.middleware.auth import require_auth
from api.schemas.schemas import ChargebackRequest, ChargebackStateUpdate, ChargebackResponse
from api.models.orm import ChargebackEvent
from chargebacks.state_machine import (
    initiate_chargeback,
    transition_chargeback,
    InvalidStateTransition,
    ChargebackNotFound,
)
from kafka.producer import LedgerFlowProducer, publish_chargeback_event
from api.dependencies import get_kafka_producer

logger = logging.getLogger("ledgerflow.routes.chargebacks")
router = APIRouter(prefix="/chargebacks", tags=["Chargebacks"])


@router.post(
    "",
    response_model=ChargebackResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Initiate a chargeback",
)
async def create_chargeback(
    payload: ChargebackRequest,
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
    producer: LedgerFlowProducer = Depends(get_kafka_producer),
):
    cb = await initiate_chargeback(
        db=db,
        transaction_id=payload.transaction_id,
        reason=payload.reason,
        amount=float(payload.amount),
        currency=payload.currency,
        metadata=payload.metadata,
    )
    await db.commit()

    try:
        publish_chargeback_event(producer, str(cb.id), None, "initiated", {
            "chargeback_id": str(cb.id),
            "transaction_id": str(cb.transaction_id),
            "reason": cb.reason,
            "amount": str(cb.amount),
        })
    except Exception as exc:
        logger.warning("Kafka publish failed for chargeback: %s", exc)

    result = await db.execute(
        select(ChargebackEvent)
        .options(selectinload(ChargebackEvent.transitions))
        .where(ChargebackEvent.id == cb.id)
    )
    cb = result.scalar_one()
    return _to_response(cb)


@router.patch(
    "/{chargeback_id}/state",
    response_model=ChargebackResponse,
    summary="Transition chargeback state",
)
async def update_chargeback_state(
    chargeback_id: uuid.UUID,
    payload: ChargebackStateUpdate,
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
    producer: LedgerFlowProducer = Depends(get_kafka_producer),
):
    try:
        prev_state_result = await db.execute(
            select(ChargebackEvent.state).where(ChargebackEvent.id == chargeback_id)
        )
        prev_state = prev_state_result.scalar_one_or_none()
        if prev_state is None:
            raise HTTPException(status_code=404, detail="Chargeback not found")

        cb = await transition_chargeback(
            db=db,
            chargeback_id=chargeback_id,
            to_state=payload.to_state,
            actor=payload.actor,
            notes=payload.notes,
        )
        await db.commit()

        try:
            publish_chargeback_event(producer, str(cb.id), prev_state, payload.to_state, {
                "chargeback_id": str(cb.id),
                "transaction_id": str(cb.transaction_id),
                "actor": payload.actor,
                "notes": payload.notes,
            })
        except Exception as exc:
            logger.warning("Kafka publish failed for chargeback transition: %s", exc)

    except ChargebackNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except InvalidStateTransition as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))

    result = await db.execute(
        select(ChargebackEvent)
        .options(selectinload(ChargebackEvent.transitions))
        .where(ChargebackEvent.id == chargeback_id)
    )
    cb = result.scalar_one()
    return _to_response(cb)


def _to_response(cb: ChargebackEvent) -> ChargebackResponse:
    return ChargebackResponse(
        id=cb.id,
        transaction_id=cb.transaction_id,
        state=cb.state,
        reason=cb.reason,
        amount=cb.amount,
        currency=cb.currency,
        initiated_at=cb.initiated_at,
        deadline_at=cb.deadline_at,
        resolved_at=cb.resolved_at,
        metadata=cb.metadata_ or {},
        transitions=[
            {
                "id": t.id,
                "chargeback_id": t.chargeback_id,
                "from_state": t.from_state,
                "to_state": t.to_state,
                "actor": t.actor,
                "notes": t.notes,
                "occurred_at": t.occurred_at,
            }
            for t in (cb.transitions or [])
        ],
    )
