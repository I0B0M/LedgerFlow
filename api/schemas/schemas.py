from __future__ import annotations
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Optional, List, Any, Dict
from pydantic import BaseModel, Field, field_validator


# ─── Auth ─────────────────────────────────────────────────────────────────────

class TokenRequest(BaseModel):
    username: str
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"


# ─── Payments ─────────────────────────────────────────────────────────────────

class PaymentRequest(BaseModel):
    idempotency_key: str = Field(..., min_length=1, max_length=255)
    payer_account_id: uuid.UUID
    payee_account_id: uuid.UUID
    amount: Decimal = Field(..., gt=0)
    currency: str = Field(default="USD", min_length=3, max_length=3)
    description: Optional[str] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("amount")
    @classmethod
    def amount_precision(cls, v: Decimal) -> Decimal:
        if v.as_tuple().exponent < -8:
            raise ValueError("amount has too many decimal places (max 8)")
        return v


class JournalEntryOut(BaseModel):
    id: uuid.UUID
    transaction_id: uuid.UUID
    account_id: uuid.UUID
    entry_type: str
    amount: Decimal
    currency: str
    created_at: datetime
    memo: Optional[str]

    model_config = {"from_attributes": True}


class PaymentResponse(BaseModel):
    id: uuid.UUID
    idempotency_key: str
    status: str
    amount: Decimal
    currency: str
    payer_account_id: uuid.UUID
    payee_account_id: uuid.UUID
    description: Optional[str]
    metadata: Dict[str, Any] = Field(default_factory=dict)
    created_at: datetime
    settled_at: Optional[datetime]
    journal_entries: List[JournalEntryOut] = Field(default_factory=list)

    model_config = {"from_attributes": True}


# ─── Accounts ─────────────────────────────────────────────────────────────────

class AccountBalance(BaseModel):
    account_id: uuid.UUID
    currency: str
    balance: Decimal
    total_debits: Decimal
    total_credits: Decimal
    as_of: datetime


# ─── Chargebacks ──────────────────────────────────────────────────────────────

class ChargebackRequest(BaseModel):
    transaction_id: uuid.UUID
    reason: str = Field(..., min_length=1, max_length=255)
    amount: Decimal = Field(..., gt=0)
    currency: str = Field(default="USD")
    metadata: Dict[str, Any] = Field(default_factory=dict)


class ChargebackStateUpdate(BaseModel):
    to_state: str
    actor: Optional[str] = None
    notes: Optional[str] = None


class ChargebackTransitionOut(BaseModel):
    id: uuid.UUID
    chargeback_id: uuid.UUID
    from_state: Optional[str]
    to_state: str
    actor: Optional[str]
    notes: Optional[str]
    occurred_at: datetime

    model_config = {"from_attributes": True}


class ChargebackResponse(BaseModel):
    id: uuid.UUID
    transaction_id: uuid.UUID
    state: str
    reason: str
    amount: Decimal
    currency: str
    initiated_at: datetime
    deadline_at: datetime
    resolved_at: Optional[datetime]
    metadata: Dict[str, Any] = Field(default_factory=dict)
    transitions: List[ChargebackTransitionOut] = Field(default_factory=list)

    model_config = {"from_attributes": True}


# ─── Reconciliation ───────────────────────────────────────────────────────────

class ReconciliationRunOut(BaseModel):
    id: uuid.UUID
    network: str
    run_date: datetime
    total_records: int
    matched_records: int
    discrepancy_count: int
    total_volume: Decimal
    match_rate: Optional[Decimal]
    status: str
    started_at: datetime
    completed_at: Optional[datetime]

    model_config = {"from_attributes": True}


class DiscrepancyOut(BaseModel):
    id: uuid.UUID
    run_id: uuid.UUID
    transaction_id: Optional[uuid.UUID]
    external_ref: Optional[str]
    discrepancy_type: str
    internal_amount: Optional[Decimal]
    external_amount: Optional[Decimal]
    delta: Optional[Decimal]
    resolved: bool
    created_at: datetime
    notes: Optional[str]

    model_config = {"from_attributes": True}


# ─── Health ────────────────────────────────────────────────────────────────────

class HealthResponse(BaseModel):
    status: str
    version: str = "1.0.0"
    checks: Dict[str, str] = Field(default_factory=dict)
