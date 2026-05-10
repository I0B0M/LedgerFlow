"""
Tests for the chargeback state machine.
Verifies valid transitions, invalid transition rejection, terminal states.
"""
import uuid
from datetime import datetime, timezone, timedelta
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from api.models.orm import Account, Transaction, ChargebackEvent
from chargebacks.state_machine import (
    initiate_chargeback,
    transition_chargeback,
    InvalidStateTransition,
    ChargebackNotFound,
    VALID_TRANSITIONS,
    TERMINAL_STATES,
)


@pytest_asyncio.fixture
async def base_transaction(db):
    """Create a settled transaction to back a chargeback."""
    payer = Account(id=uuid.uuid4(), name="CB Payer", type="asset", currency="USD")
    payee = Account(id=uuid.uuid4(), name="CB Payee", type="asset", currency="USD")
    db.add(payer)
    db.add(payee)

    txn = Transaction(
        id=uuid.uuid4(),
        idempotency_key=f"cb-txn-{uuid.uuid4()}",
        status="settled",
        amount=Decimal("500.00"),
        currency="USD",
        payer_account_id=payer.id,
        payee_account_id=payee.id,
        settled_at=datetime.now(timezone.utc),
    )
    db.add(txn)
    await db.flush()
    return txn


class TestChargebackStateMachine:

    @pytest.mark.asyncio
    async def test_initiate_chargeback(self, db, base_transaction):
        cb = await initiate_chargeback(
            db=db,
            transaction_id=base_transaction.id,
            reason="Unauthorized transaction",
            amount=500.0,
        )
        assert cb.state == "initiated"
        assert cb.transaction_id == base_transaction.id
        assert cb.deadline_at > datetime.now(timezone.utc)

    @pytest.mark.asyncio
    async def test_initiated_to_evidence_submitted(self, db, base_transaction):
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        cb2 = await transition_chargeback(db, cb.id, "evidence_submitted", actor="merchant")
        assert cb2.state == "evidence_submitted"

    @pytest.mark.asyncio
    async def test_initiated_to_disputed(self, db, base_transaction):
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        cb2 = await transition_chargeback(db, cb.id, "disputed")
        assert cb2.state == "disputed"

    @pytest.mark.asyncio
    async def test_disputed_to_resolved_won(self, db, base_transaction):
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        await transition_chargeback(db, cb.id, "disputed")
        cb3 = await transition_chargeback(db, cb.id, "resolved_won", notes="Evidence accepted")
        assert cb3.state == "resolved_won"
        assert cb3.resolved_at is not None

    @pytest.mark.asyncio
    async def test_disputed_to_resolved_lost(self, db, base_transaction):
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        await transition_chargeback(db, cb.id, "disputed")
        cb3 = await transition_chargeback(db, cb.id, "resolved_lost")
        assert cb3.state == "resolved_lost"

    @pytest.mark.asyncio
    async def test_invalid_transition_from_initiated_to_resolved(self, db, base_transaction):
        """Cannot jump from initiated directly to resolved_won."""
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        with pytest.raises(InvalidStateTransition):
            await transition_chargeback(db, cb.id, "resolved_won")

    @pytest.mark.asyncio
    async def test_invalid_transition_backwards(self, db, base_transaction):
        """Cannot go from disputed back to initiated."""
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        await transition_chargeback(db, cb.id, "disputed")
        with pytest.raises(InvalidStateTransition):
            await transition_chargeback(db, cb.id, "initiated")

    @pytest.mark.asyncio
    async def test_terminal_state_no_further_transitions(self, db, base_transaction):
        """Resolved states are terminal — no further transitions allowed."""
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        await transition_chargeback(db, cb.id, "disputed")
        await transition_chargeback(db, cb.id, "resolved_won")
        with pytest.raises(InvalidStateTransition):
            await transition_chargeback(db, cb.id, "disputed")

    @pytest.mark.asyncio
    async def test_chargeback_not_found(self, db):
        with pytest.raises(ChargebackNotFound):
            await transition_chargeback(db, uuid.uuid4(), "disputed")

    @pytest.mark.asyncio
    async def test_transition_audit_log(self, db, base_transaction):
        """Each transition creates a ChargebackTransition record."""
        cb = await initiate_chargeback(db, base_transaction.id, "Fraud", 500.0)
        await transition_chargeback(db, cb.id, "disputed", actor="system", notes="Auto-escalated")

        result = await db.execute(
            select(ChargebackEvent).where(ChargebackEvent.id == cb.id)
        )
        cb_loaded = result.scalar_one()
        # transitions loaded lazily; check via raw select
        from api.models.orm import ChargebackTransition
        trans_result = await db.execute(
            select(ChargebackTransition).where(ChargebackTransition.chargeback_id == cb.id)
        )
        transitions = trans_result.scalars().all()
        assert len(transitions) == 2  # initiated + disputed

    def test_valid_transitions_coverage(self):
        """All states have defined transitions."""
        all_states = set(VALID_TRANSITIONS.keys())
        assert "initiated" in all_states
        assert "resolved_won" in TERMINAL_STATES
        assert "resolved_lost" in TERMINAL_STATES
        assert not VALID_TRANSITIONS["resolved_won"]  # empty set
        assert not VALID_TRANSITIONS["resolved_lost"]
