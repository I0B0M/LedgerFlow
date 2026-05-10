"""
Double-entry ledger engine.

Every payment creates exactly two balanced journal entries:
  - DEBIT  on the payer account  (money leaves)
  - CREDIT on the payee account  (money arrives)

The PostgreSQL trigger `trg_check_ledger_balance` enforces that
debit_sum == credit_sum at the DB level. This module enforces it
at the application level as a defence-in-depth measure.
"""
from __future__ import annotations

import uuid
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Tuple

from sqlalchemy import select, func, text
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.orm import Account, Transaction, JournalEntry

logger = logging.getLogger("ledgerflow.ledger")


class LedgerError(Exception):
    pass


class LedgerImbalanceError(LedgerError):
    pass


async def post_transaction(
    db: AsyncSession,
    idempotency_key: str,
    payer_account_id: uuid.UUID,
    payee_account_id: uuid.UUID,
    amount: Decimal,
    currency: str = "USD",
    description: str | None = None,
    metadata: dict | None = None,
) -> Transaction:
    """
    Atomically create a Transaction + two balanced JournalEntries.
    Raises LedgerImbalanceError if the entries don't balance (should never happen).
    """
    if amount <= 0:
        raise LedgerError(f"Amount must be positive, got {amount}")

    txn = Transaction(
        idempotency_key=idempotency_key,
        payer_account_id=payer_account_id,
        payee_account_id=payee_account_id,
        amount=amount,
        currency=currency,
        description=description,
        metadata_=metadata or {},
        status="pending",
    )
    db.add(txn)
    await db.flush()  # obtain txn.id without committing

    debit_entry = JournalEntry(
        transaction_id=txn.id,
        account_id=payer_account_id,
        entry_type="debit",
        amount=amount,
        currency=currency,
        memo=f"Payment to {payee_account_id}",
    )
    credit_entry = JournalEntry(
        transaction_id=txn.id,
        account_id=payee_account_id,
        entry_type="credit",
        amount=amount,
        currency=currency,
        memo=f"Payment from {payer_account_id}",
    )

    # Application-level balance check (DB trigger is the real guard)
    if debit_entry.amount != credit_entry.amount:
        raise LedgerImbalanceError(
            f"Ledger imbalance: debit={debit_entry.amount} credit={credit_entry.amount}"
        )

    db.add(debit_entry)
    db.add(credit_entry)
    await db.flush()

    txn.status = "settled"
    txn.settled_at = datetime.now(timezone.utc)
    await db.flush()

    logger.info(
        '{"event":"ledger_post","txn_id":"%s","amount":%s,"currency":"%s"}',
        txn.id, amount, currency,
    )
    return txn


async def get_account_balance(
    db: AsyncSession,
    account_id: uuid.UUID,
    currency: str = "USD",
) -> dict:
    """
    Compute real-time balance from journal entries.
    Balance = total_credits - total_debits for asset accounts.
    """
    result = await db.execute(
        select(
            func.coalesce(
                func.sum(JournalEntry.amount).filter(JournalEntry.entry_type == "credit"), 0
            ).label("total_credits"),
            func.coalesce(
                func.sum(JournalEntry.amount).filter(JournalEntry.entry_type == "debit"), 0
            ).label("total_debits"),
        ).where(
            JournalEntry.account_id == account_id,
            JournalEntry.currency == currency,
        )
    )
    row = result.one()
    balance = Decimal(str(row.total_credits)) - Decimal(str(row.total_debits))
    return {
        "account_id": account_id,
        "currency": currency,
        "balance": balance,
        "total_credits": Decimal(str(row.total_credits)),
        "total_debits": Decimal(str(row.total_debits)),
        "as_of": datetime.now(timezone.utc),
    }
