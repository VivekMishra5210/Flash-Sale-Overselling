import uuid

from fastapi import APIRouter

from app.api.deps import CustomerIdDep, SessionDep, StrategyDep
from app.schemas.reservations import ReservationCreate, ReservationResponse
from app.services import reservations

router = APIRouter(prefix="/v1", tags=["reservations"])


@router.post("/sales/{sale_id}/reservations", status_code=201)
async def create_reservation(
    sale_id: uuid.UUID,
    body: ReservationCreate,
    customer_id: CustomerIdDep,
    session: SessionDep,
    strategy: StrategyDep,
) -> ReservationResponse:
    return await reservations.create_reservation(
        session, strategy, sale_id=sale_id, customer_id=customer_id, quantity=body.quantity
    )


@router.delete("/reservations/{reservation_id}", status_code=204)
async def release_reservation(
    reservation_id: uuid.UUID,
    customer_id: CustomerIdDep,
    session: SessionDep,
    strategy: StrategyDep,
) -> None:
    await reservations.release_reservation(
        session, strategy, reservation_id=reservation_id, customer_id=customer_id
    )
