"""
Chargeback state machine.

Valid transitions:
  initiated          → evidence_submitted | disputed
  evidence_submitted → disputed
  disputed           → resolved_won | resolved_lost
  resolved_won       — terminal
  resolved_lost      — terminal

Any other transition raises InvalidStateTransition.
"""
from __future__ import annotations

import uuid
import logging
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from api.models.orm import ChargebackEvent, ChargebackTransition

logger = logging.getLogger("ledgerflow.chargebacks")

TERMINAL_STATES = frozenset({"resolved_won", "resolved_lost"})

VALID_TRANSITIONS: dict[str, set[str]] = {
    "initiated":          {"evidence_submitted", "disputed"},
    "evidence_submitted": {"disputed"},
    "disputed":           {"resolved_won", "resolved_lost"},
    "resolved_won":       set(),
    "resolved_lost":      set(),
}


class InvalidStateTransition(Exception):
    pass


class ChargebackNotFound(Exception):
    pass


async def initiate_chargeback(
    db: AsyncSession,
    transaction_id: uuid.UUID,
    reason: str,
    amount: float,
    currency: str = "USD",
    metadata: dict | None = None,
) -> ChargebackEvent:
    from datetime import timedelta

    cb = ChargebackEvent(
        transaction_id=transaction_id,
        state="initiated",
        reason=reason,
        amount=amount,
        currency=currency,
        initiated_at=datetime.now(timezone.utc),
        deadline_at=datetime.now(timezone.utc) + timedelta(days=7),
        metadata_=metadata or {},
    )
    db.add(cb)
    await db.flush()

    transition = ChargebackTransition(
        chargeback_id=cb.id,
        from_state=None,
        to_state="initiated",
        actor="system",
        notes="Chargeback initiated",
    )
    db.add(transition)
    await db.flush()

    logger.info(
        '{"event":"chargeback_initiated","id":"%s","txn_id":"%s"}',
        cb.id, transaction_id,
    )
    return cb


async def transition_chargeback(
    db: AsyncSession,
    chargeback_id: uuid.UUID,
    to_state: str,
    actor: str | None = None,
    notes: str | None = None,
) -> ChargebackEvent:
    result = await db.execute(
        select(ChargebackEvent).where(ChargebackEvent.id == chargeback_id)
    )
    cb = result.scalar_one_or_none()
    if cb is None:
        raise ChargebackNotFound(f"Chargeback {chargeback_id} not found")

    current_state = cb.state
    allowed = VALID_TRANSITIONS.get(current_state, set())
    if to_state not in allowed:
        raise InvalidStateTransition(
            f"Cannot transition chargeback from '{current_state}' to '{to_state}'. "
            f"Allowed: {sorted(allowed) or 'none (terminal state)'}"
        )

    from_state = current_state
    cb.state = to_state
    if to_state in TERMINAL_STATES:
        cb.resolved_at = datetime.now(timezone.utc)

    transition = ChargebackTransition(
        chargeback_id=cb.id,
        from_state=from_state,
        to_state=to_state,
        actor=actor or "system",
        notes=notes,
    )
    db.add(transition)
    await db.flush()

    logger.info(
        '{"event":"chargeback_transition","id":"%s","from":"%s","to":"%s"}',
        chargeback_id, from_state, to_state,
    )
    return cb
