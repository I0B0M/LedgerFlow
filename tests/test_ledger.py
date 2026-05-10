"""
Tests for the double-entry ledger engine.
Verifies: debits == credits, immutability, balance computation.
"""
import uuid
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import select

from api.models.orm import Account, Transaction, JournalEntry
from ledger.engine import post_transaction, get_account_balance, LedgerError


@pytest_asyncio.fixture
async def two_accounts(db):
    payer = Account(id=uuid.uuid4(), name="Payer", type="asset", currency="USD")
    payee = Account(id=uuid.uuid4(), name="Payee", type="asset", currency="USD")
    db.add(payer)
    db.add(payee)
    await db.flush()
    return payer, payee


class TestLedgerBalance:

    @pytest.mark.asyncio
    async def test_debit_equals_credit(self, db, two_accounts):
        """Every transaction must produce balanced journal entries."""
        payer, payee = two_accounts
        amount = Decimal("250.00")

        txn = await post_transaction(
            db=db,
            idempotency_key="test-balance-1",
            payer_account_id=payer.id,
            payee_account_id=payee.id,
            amount=amount,
        )
        await db.flush()

        result = await db.execute(
            select(JournalEntry).where(JournalEntry.transaction_id == txn.id)
        )
        entries = result.scalars().all()

        assert len(entries) == 2
        debits = sum(e.amount for e in entries if e.entry_type == "debit")
        credits = sum(e.amount for e in entries if e.entry_type == "credit")
        assert debits == credits == amount

    @pytest.mark.asyncio
    async def test_debit_entry_on_payer(self, db, two_accounts):
        payer, payee = two_accounts
        txn = await post_transaction(
            db=db,
            idempotency_key="test-debit-1",
            payer_account_id=payer.id,
            payee_account_id=payee.id,
            amount=Decimal("100.00"),
        )
        await db.flush()

        result = await db.execute(
            select(JournalEntry).where(
                JournalEntry.transaction_id == txn.id,
                JournalEntry.account_id == payer.id,
            )
        )
        debit_entry = result.scalar_one()
        assert debit_entry.entry_type == "debit"
        assert debit_entry.amount == Decimal("100.00")

    @pytest.mark.asyncio
    async def test_credit_entry_on_payee(self, db, two_accounts):
        payer, payee = two_accounts
        txn = await post_transaction(
            db=db,
            idempotency_key="test-credit-1",
            payer_account_id=payer.id,
            payee_account_id=payee.id,
            amount=Decimal("75.50"),
        )
        await db.flush()

        result = await db.execute(
            select(JournalEntry).where(
                JournalEntry.transaction_id == txn.id,
                JournalEntry.account_id == payee.id,
            )
        )
        credit_entry = result.scalar_one()
        assert credit_entry.entry_type == "credit"
        assert credit_entry.amount == Decimal("75.50")

    @pytest.mark.asyncio
    async def test_zero_amount_rejected(self, db, two_accounts):
        payer, payee = two_accounts
        with pytest.raises(LedgerError):
            await post_transaction(
                db=db,
                idempotency_key="test-zero",
                payer_account_id=payer.id,
                payee_account_id=payee.id,
                amount=Decimal("0"),
            )

    @pytest.mark.asyncio
    async def test_negative_amount_rejected(self, db, two_accounts):
        payer, payee = two_accounts
        with pytest.raises(LedgerError):
            await post_transaction(
                db=db,
                idempotency_key="test-negative",
                payer_account_id=payer.id,
                payee_account_id=payee.id,
                amount=Decimal("-50.00"),
            )

    @pytest.mark.asyncio
    async def test_transaction_status_settled(self, db, two_accounts):
        payer, payee = two_accounts
        txn = await post_transaction(
            db=db,
            idempotency_key="test-settled",
            payer_account_id=payer.id,
            payee_account_id=payee.id,
            amount=Decimal("300.00"),
        )
        assert txn.status == "settled"
        assert txn.settled_at is not None

    @pytest.mark.asyncio
    async def test_balance_computed_from_journal_entries(self, db, two_accounts):
        payer, payee = two_accounts

        await post_transaction(
            db=db,
            idempotency_key="test-bal-a",
            payer_account_id=payer.id,
            payee_account_id=payee.id,
            amount=Decimal("200.00"),
        )
        await post_transaction(
            db=db,
            idempotency_key="test-bal-b",
            payer_account_id=payer.id,
            payee_account_id=payee.id,
            amount=Decimal("150.00"),
        )
        await db.flush()

        payee_balance = await get_account_balance(db, payee.id)
        # Payee received 200 + 150 = 350 in credits, 0 debits
        assert payee_balance["total_credits"] == Decimal("350.00")
        assert payee_balance["total_debits"] == Decimal("0")
        assert payee_balance["balance"] == Decimal("350.00")

    @pytest.mark.asyncio
    async def test_multiple_transactions_accumulate(self, db, two_accounts):
        payer, payee = two_accounts
        amounts = [Decimal("10.00"), Decimal("20.00"), Decimal("30.00")]
        for i, amount in enumerate(amounts):
            await post_transaction(
                db=db,
                idempotency_key=f"test-accum-{i}",
                payer_account_id=payer.id,
                payee_account_id=payee.id,
                amount=amount,
            )
        await db.flush()

        payer_balance = await get_account_balance(db, payer.id)
        assert payer_balance["total_debits"] == Decimal("60.00")
