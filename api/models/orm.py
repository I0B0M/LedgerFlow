import uuid
from datetime import datetime, timezone
from decimal import Decimal
from sqlalchemy import (
    Column, String, Numeric, DateTime, Boolean, Text,
    ForeignKey, CheckConstraint, UniqueConstraint, Index,
    func
)
from sqlalchemy import Uuid as UUID
from sqlalchemy.types import JSON as JSONB
from sqlalchemy.orm import relationship
from api.database import Base


def utcnow():
    return datetime.now(timezone.utc)


class Account(Base):
    __tablename__ = "accounts"

    id         = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name       = Column(String(255), nullable=False)
    type       = Column(String(50), nullable=False)
    currency   = Column(String(3), nullable=False, default="USD")
    created_at = Column(DateTime(timezone=True), nullable=False, default=utcnow)
    metadata_  = Column("metadata", JSONB, nullable=False, default=dict)

    journal_entries = relationship("JournalEntry", back_populates="account")


class Transaction(Base):
    __tablename__ = "transactions"

    id               = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    idempotency_key  = Column(String(255), unique=True, nullable=False)
    status           = Column(String(50), nullable=False, default="pending")
    amount           = Column(Numeric(20, 8), nullable=False)
    currency         = Column(String(3), nullable=False, default="USD")
    payer_account_id = Column(UUID(as_uuid=True), ForeignKey("accounts.id"), nullable=False)
    payee_account_id = Column(UUID(as_uuid=True), ForeignKey("accounts.id"), nullable=False)
    description      = Column(Text)
    metadata_        = Column("metadata", JSONB, nullable=False, default=dict)
    created_at       = Column(DateTime(timezone=True), nullable=False, default=utcnow)
    settled_at       = Column(DateTime(timezone=True))

    payer   = relationship("Account", foreign_keys=[payer_account_id])
    payee   = relationship("Account", foreign_keys=[payee_account_id])
    entries = relationship("JournalEntry", back_populates="transaction")


class JournalEntry(Base):
    __tablename__ = "journal_entries"

    id             = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    transaction_id = Column(UUID(as_uuid=True), ForeignKey("transactions.id"), nullable=False)
    account_id     = Column(UUID(as_uuid=True), ForeignKey("accounts.id"), nullable=False)
    entry_type     = Column(String(10), nullable=False)
    amount         = Column(Numeric(20, 8), nullable=False)
    currency       = Column(String(3), nullable=False, default="USD")
    created_at     = Column(DateTime(timezone=True), nullable=False, default=utcnow)
    memo           = Column(Text)

    transaction = relationship("Transaction", back_populates="entries")
    account     = relationship("Account", back_populates="journal_entries")


class ReconciliationRun(Base):
    __tablename__ = "reconciliation_runs"

    id                = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    network           = Column(String(50), nullable=False)
    run_date          = Column(DateTime(timezone=True), nullable=False)
    total_records     = Column(Numeric, nullable=False, default=0)
    matched_records   = Column(Numeric, nullable=False, default=0)
    discrepancy_count = Column(Numeric, nullable=False, default=0)
    total_volume      = Column(Numeric(20, 8), nullable=False, default=0)
    match_rate        = Column(Numeric(5, 4))
    status            = Column(String(50), nullable=False, default="running")
    started_at        = Column(DateTime(timezone=True), nullable=False, default=utcnow)
    completed_at      = Column(DateTime(timezone=True))
    metadata_         = Column("metadata", JSONB, nullable=False, default=dict)

    discrepancies = relationship("ReconciliationDiscrepancy", back_populates="run")


class ReconciliationDiscrepancy(Base):
    __tablename__ = "reconciliation_discrepancies"

    id               = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id           = Column(UUID(as_uuid=True), ForeignKey("reconciliation_runs.id"), nullable=False)
    transaction_id   = Column(UUID(as_uuid=True), ForeignKey("transactions.id"))
    external_ref     = Column(String(255))
    discrepancy_type = Column(String(50), nullable=False)
    internal_amount  = Column(Numeric(20, 8))
    external_amount  = Column(Numeric(20, 8))
    delta            = Column(Numeric(20, 8))
    resolved         = Column(Boolean, nullable=False, default=False)
    created_at       = Column(DateTime(timezone=True), nullable=False, default=utcnow)
    notes            = Column(Text)

    run = relationship("ReconciliationRun", back_populates="discrepancies")


class ChargebackEvent(Base):
    __tablename__ = "chargeback_events"

    id             = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    transaction_id = Column(UUID(as_uuid=True), ForeignKey("transactions.id"), nullable=False)
    state          = Column(String(50), nullable=False, default="initiated")
    reason         = Column(String(255), nullable=False)
    amount         = Column(Numeric(20, 8), nullable=False)
    currency       = Column(String(3), nullable=False, default="USD")
    initiated_at   = Column(DateTime(timezone=True), nullable=False, default=utcnow)
    deadline_at    = Column(DateTime(timezone=True), nullable=False)
    resolved_at    = Column(DateTime(timezone=True))
    metadata_      = Column("metadata", JSONB, nullable=False, default=dict)

    transaction = relationship("Transaction")
    transitions = relationship("ChargebackTransition", back_populates="chargeback")


class ChargebackTransition(Base):
    __tablename__ = "chargeback_transitions"

    id            = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    chargeback_id = Column(UUID(as_uuid=True), ForeignKey("chargeback_events.id"), nullable=False)
    from_state    = Column(String(50))
    to_state      = Column(String(50), nullable=False)
    actor         = Column(String(255))
    notes         = Column(Text)
    occurred_at   = Column(DateTime(timezone=True), nullable=False, default=utcnow)

    chargeback = relationship("ChargebackEvent", back_populates="transitions")
