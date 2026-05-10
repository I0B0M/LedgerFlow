import uuid
from typing import List
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from api.database import get_db
from api.middleware.auth import require_auth
from api.schemas.schemas import ReconciliationRunOut, DiscrepancyOut
from api.models.orm import ReconciliationRun, ReconciliationDiscrepancy

router = APIRouter(prefix="/reconciliation", tags=["Reconciliation"])


@router.get(
    "/runs",
    response_model=List[ReconciliationRunOut],
    summary="List all reconciliation runs",
)
async def list_runs(
    limit: int = 50,
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
):
    result = await db.execute(
        select(ReconciliationRun)
        .order_by(ReconciliationRun.started_at.desc())
        .limit(limit)
    )
    runs = result.scalars().all()
    return [_run_to_out(r) for r in runs]


@router.get(
    "/runs/{run_id}",
    response_model=ReconciliationRunOut,
    summary="Get a reconciliation run",
)
async def get_run(
    run_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
):
    result = await db.execute(select(ReconciliationRun).where(ReconciliationRun.id == run_id))
    run = result.scalar_one_or_none()
    if run is None:
        raise HTTPException(status_code=404, detail="Reconciliation run not found")
    return _run_to_out(run)


@router.get(
    "/runs/{run_id}/discrepancies",
    response_model=List[DiscrepancyOut],
    summary="Get discrepancies for a reconciliation run",
)
async def get_discrepancies(
    run_id: uuid.UUID,
    limit: int = 100,
    db: AsyncSession = Depends(get_db),
    _auth: dict = Depends(require_auth),
):
    result = await db.execute(
        select(ReconciliationDiscrepancy)
        .where(ReconciliationDiscrepancy.run_id == run_id)
        .order_by(ReconciliationDiscrepancy.created_at)
        .limit(limit)
    )
    items = result.scalars().all()
    return [_disc_to_out(d) for d in items]


def _run_to_out(r: ReconciliationRun) -> ReconciliationRunOut:
    return ReconciliationRunOut(
        id=r.id,
        network=r.network,
        run_date=r.run_date,
        total_records=int(r.total_records),
        matched_records=int(r.matched_records),
        discrepancy_count=int(r.discrepancy_count),
        total_volume=r.total_volume,
        match_rate=r.match_rate,
        status=r.status,
        started_at=r.started_at,
        completed_at=r.completed_at,
    )


def _disc_to_out(d: ReconciliationDiscrepancy) -> DiscrepancyOut:
    return DiscrepancyOut(
        id=d.id,
        run_id=d.run_id,
        transaction_id=d.transaction_id,
        external_ref=d.external_ref,
        discrepancy_type=d.discrepancy_type,
        internal_amount=d.internal_amount,
        external_amount=d.external_amount,
        delta=d.delta,
        resolved=d.resolved,
        created_at=d.created_at,
        notes=d.notes,
    )
