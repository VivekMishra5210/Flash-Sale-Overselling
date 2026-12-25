import uuid

from fastapi import APIRouter, Response

from app.api.deps import (
    AdmissionTokenDep,
    CustomerIdDep,
    IdempotencyKeyDep,
    SessionDep,
    StrategyDep,
    WaitingRoomDep,
)
from app.schemas.reservations import ReservationCreate, ReservationResponse
from app.services import reservations
from app.services.idempotency import REPLAYED_HEADER

router = APIRouter(prefix="/v1", tags=["reservations"])


@router.post("/sales/{sale_id}/reservations", status_code=201)
async def create_reservation(
    sale_id: uuid.UUID,
    body: ReservationCreate,
    customer_id: CustomerIdDep,
    idempotency_key: IdempotencyKeyDep,
    session: SessionDep,
    strategy: StrategyDep,
    waiting_room: WaitingRoomDep,
    response: Response,
    admission_token: AdmissionTokenDep = None,
) -> ReservationResponse:
    created = await reservations.create_reservation(
        session,
        strategy,
        sale_id=sale_id,
        customer_id=customer_id,
        quantity=body.quantity,
        idempotency_key=idempotency_key,
        waiting_room=waiting_room,
        admission_token=admission_token,
    )
    if created.replayed:
        response.headers[REPLAYED_HEADER] = "true"
    return created.reservation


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
