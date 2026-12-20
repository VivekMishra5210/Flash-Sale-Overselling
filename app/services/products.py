"""Products. Every query is scoped to the calling tenant."""

import uuid

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import Product
from app.schemas.products import ProductCreate


def product_not_found(product_id: uuid.UUID) -> AppError:
    return AppError(
        code="PRODUCT_NOT_FOUND",
        status=404,
        title="Product not found",
        detail=f"No product {product_id}.",
    )


async def create_product(
    session: AsyncSession, tenant_id: uuid.UUID, data: ProductCreate
) -> Product:
    async with session.begin():
        # The unique constraint decides, so two simultaneous requests cannot both succeed.
        product: Product | None = await session.scalar(
            insert(Product)
            .values(id=uuid.uuid4(), tenant_id=tenant_id, **data.model_dump())
            .on_conflict_do_nothing(index_elements=[Product.tenant_id, Product.sku])
            .returning(Product)
        )
        if product is None:
            raise AppError(
                code="SKU_ALREADY_EXISTS",
                status=409,
                title="SKU already exists",
                detail=f"You already have a product with SKU {data.sku!r}.",
            )
    return product


async def get_product(
    session: AsyncSession, tenant_id: uuid.UUID, product_id: uuid.UUID
) -> Product:
    async with session.begin():
        product = await session.scalar(
            select(Product).where(Product.id == product_id, Product.tenant_id == tenant_id)
        )
    if product is None:
        raise product_not_found(product_id)
    return product
