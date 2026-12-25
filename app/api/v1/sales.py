import uuid

from fastapi import APIRouter

from app.api.deps import SessionDep, StrategyDep, TenantIdDep, WaitingRoomDep
from app.schemas.sales import SaleCreate, SaleResponse, SaleStats
from app.services import sales

router = APIRouter(prefix="/v1/sales", tags=["sales"])


@router.post("", status_code=201)
async def create_sale(
    body: SaleCreate,
    tenant_id: TenantIdDep,
    session: SessionDep,
    strategy: StrategyDep,
    waiting_room: WaitingRoomDep,
) -> SaleResponse:
    sale = await sales.create_sale(session, strategy, waiting_room, tenant_id, body)
    return SaleResponse.model_validate(sale)


@router.get("/{sale_id}")
async def get_sale(sale_id: uuid.UUID, tenant_id: TenantIdDep, session: SessionDep) -> SaleResponse:
    return SaleResponse.model_validate(await sales.get_sale(session, tenant_id, sale_id))


@router.get("/{sale_id}/stats")
async def get_stats(sale_id: uuid.UUID, tenant_id: TenantIdDep, session: SessionDep) -> SaleStats:
    return await sales.get_stats(session, tenant_id, sale_id)
