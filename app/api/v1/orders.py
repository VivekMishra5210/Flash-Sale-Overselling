import uuid

from fastapi import APIRouter, Response

from app.api.deps import CustomerIdDep, IdempotencyKeyDep, PaymentsDep, SessionDep, StrategyDep
from app.schemas.orders import CheckoutResponse, OrderResponse
from app.services import checkout, orders
from app.services.idempotency import REPLAYED_HEADER

router = APIRouter(prefix="/v1", tags=["orders"])


@router.post("/reservations/{reservation_id}/checkout", status_code=201)
async def start_checkout(
    reservation_id: uuid.UUID,
    customer_id: CustomerIdDep,
    idempotency_key: IdempotencyKeyDep,
    session: SessionDep,
    strategy: StrategyDep,
    payments: PaymentsDep,
    response: Response,
) -> CheckoutResponse:
    started = await checkout.start_checkout(
        session,
        strategy,
        payments,
        reservation_id=reservation_id,
        customer_id=customer_id,
        idempotency_key=idempotency_key,
    )
    if started.replayed:
        response.headers[REPLAYED_HEADER] = "true"
    return started.checkout


@router.get("/orders/{order_id}")
async def get_order(
    order_id: uuid.UUID, customer_id: CustomerIdDep, session: SessionDep
) -> OrderResponse:
    return await orders.get_order(session, order_id=order_id, customer_id=customer_id)
