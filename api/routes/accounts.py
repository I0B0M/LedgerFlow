import uuid
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from api.database import get_db
from api.middleware.auth import require_auth
from api.schemas.schemas import AccountBalance
from api.models.orm import Account
from ledger.engine import get_account_balance

router = APIRouter(prefix="/accounts", tags=["Accounts"])


@router.get(
    "/{account_id}/balance",
    response_model=AccountBalance,
    summary="Get real-time account balance",
    description="Computes balance from journal entries — never stored, always calculated.",
)
async def account_balance(
    account_id: uuid.UUID,
    currency: str = "USD",
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
):
    result = await db.execute(select(Account).where(Account.id == account_id))
    account = result.scalar_one_or_none()
    if account is None:
        raise HTTPException(status_code=404, detail="Account not found")

    balance_data = await get_account_balance(db, account_id, currency)
    return AccountBalance(**balance_data)
