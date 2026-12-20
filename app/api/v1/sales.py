import uuid

from fastapi import APIRouter

from app.api.deps import SessionDep, StrategyDep, TenantIdDep
from app.schemas.sales import SaleCreate, SaleResponse, SaleStats
from app.services import sales

router = APIRouter(prefix="/v1/sales", tags=["sales"])


@router.post("", status_code=201)
async def create_sale(
    body: SaleCreate, tenant_id: TenantIdDep, session: SessionDep, strategy: StrategyDep
) -> SaleResponse:
    return SaleResponse.model_validate(await sales.create_sale(session, strategy, tenant_id, body))


@router.get("/{sale_id}")
async def get_sale(sale_id: uuid.UUID, tenant_id: TenantIdDep, session: SessionDep) -> SaleResponse:
    return SaleResponse.model_validate(await sales.get_sale(session, tenant_id, sale_id))


@router.get("/{sale_id}/stats")
async def get_stats(sale_id: uuid.UUID, tenant_id: TenantIdDep, session: SessionDep) -> SaleStats:
    return await sales.get_stats(session, tenant_id, sale_id)
