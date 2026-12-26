"""Dev/bench operations. Mounted only when `ADMIN_TOKEN` is set (app/main.py)."""

import uuid
from datetime import timedelta

from fastapi import APIRouter, Depends

from app.api.deps import ResourcesDep, SessionDep, require_admin
from app.core.errors import sale_not_found
from app.schemas.admin import (
    CheckOut,
    DriftOut,
    InvariantsResponse,
    ReconciledOut,
    RedisOut,
    RuntimeConfig,
    SnapshotOut,
)
from app.services import drift, invariants, reconcile, sales

router = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(require_admin)])


@router.get("/sales/{sale_id}/invariants")
async def get_invariants(
    sale_id: uuid.UUID, session: SessionDep, resources: ResourcesDep
) -> InvariantsResponse:
    report = await invariants.check_sale(session, sale_id, resources.strategy)
    if report is None:
        raise sale_not_found(sale_id)
    found = await drift.summary(session, sale_id)
    contention = resources.strategy.contention
    return InvariantsResponse(
        sale_id=report.sale_id,
        ok=report.ok,
        snapshot=SnapshotOut.model_validate(report.snapshot),
        checks=[CheckOut.model_validate(check) for check in report.checks],
        redis=RedisOut.model_validate(report.redis) if report.redis else None,
        drift=DriftOut.model_validate(found),
        runtime=RuntimeConfig(
            strategy=resources.strategy.name,
            db_pool_size=resources.settings.db_pool_size,
            naive_race_delay_ms=resources.settings.naive_race_delay_ms,
            conflicts=contention.conflicts if contention else None,
            retries=contention.retries if contention else None,
            resumed_payments=resources.strategy.resumed_payments,
        ),
    )


@router.post("/reconcile")
async def reconcile_now(
    session: SessionDep, resources: ResourcesDep, sale_id: uuid.UUID | None = None
) -> list[ReconciledOut]:
    """What the reconciler does every few seconds, now, and with every reservation compared."""
    outcomes = await reconcile.reconcile_now(
        session,
        resources.engine,
        resources.strategy,
        resources.payments,
        timedelta(hours=resources.settings.idempotency_retention_hours),
        sale_id,
    )
    if outcomes is None:
        assert sale_id is not None
        raise sale_not_found(sale_id)
    return [ReconciledOut(sale_id=id_, outcome=outcome) for id_, outcome in outcomes]


@router.post("/sales/{sale_id}/reset", status_code=204)
async def reset_sale(sale_id: uuid.UUID, session: SessionDep, resources: ResourcesDep) -> None:
    await sales.reset_sale(session, resources.strategy, sale_id, resources.waiting_room)
