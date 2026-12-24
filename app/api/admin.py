"""Dev/bench operations. Mounted only when `ADMIN_TOKEN` is set (app/main.py)."""

import uuid

from fastapi import APIRouter, Depends

from app.api.deps import ResourcesDep, SessionDep, StrategyDep, require_admin
from app.schemas.admin import CheckOut, InvariantsResponse, RedisOut, RuntimeConfig, SnapshotOut
from app.services import invariants, sales

router = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(require_admin)])


@router.get("/sales/{sale_id}/invariants")
async def get_invariants(
    sale_id: uuid.UUID, session: SessionDep, resources: ResourcesDep
) -> InvariantsResponse:
    report = await invariants.check_sale(session, sale_id, resources.strategy)
    if report is None:
        raise sales.sale_not_found(sale_id)
    contention = resources.strategy.contention
    return InvariantsResponse(
        sale_id=report.sale_id,
        ok=report.ok,
        snapshot=SnapshotOut.model_validate(report.snapshot),
        checks=[CheckOut.model_validate(check) for check in report.checks],
        redis=RedisOut.model_validate(report.redis) if report.redis else None,
        runtime=RuntimeConfig(
            strategy=resources.strategy.name,
            db_pool_size=resources.settings.db_pool_size,
            naive_race_delay_ms=resources.settings.naive_race_delay_ms,
            conflicts=contention.conflicts if contention else None,
            retries=contention.retries if contention else None,
            resumed_payments=resources.strategy.resumed_payments,
        ),
    )


@router.post("/sales/{sale_id}/reset", status_code=204)
async def reset_sale(sale_id: uuid.UUID, session: SessionDep, strategy: StrategyDep) -> None:
    await sales.reset_sale(session, strategy, sale_id)
