import uuid

from fastapi import APIRouter

from app.api.deps import SessionDep, TenantIdDep
from app.schemas.products import ProductCreate, ProductResponse
from app.services import products

router = APIRouter(prefix="/v1/products", tags=["products"])


@router.post("", status_code=201)
async def create_product(
    body: ProductCreate, tenant_id: TenantIdDep, session: SessionDep
) -> ProductResponse:
    return ProductResponse.model_validate(await products.create_product(session, tenant_id, body))


@router.get("/{product_id}")
async def get_product(
    product_id: uuid.UUID, tenant_id: TenantIdDep, session: SessionDep
) -> ProductResponse:
    return ProductResponse.model_validate(
        await products.get_product(session, tenant_id, product_id)
    )
