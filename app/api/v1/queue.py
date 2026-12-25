import uuid

from fastapi import APIRouter

from app.api.deps import CustomerIdDep, SessionDep, TicketIdPath, WaitingRoomDep
from app.schemas.queue import QueueTicket

router = APIRouter(prefix="/v1/sales/{sale_id}/queue", tags=["queue"])


@router.post("", status_code=201)
async def join_queue(
    sale_id: uuid.UUID,
    customer_id: CustomerIdDep,
    session: SessionDep,
    waiting_room: WaitingRoomDep,
) -> QueueTicket:
    return await waiting_room.join(session, sale_id, customer_id)


@router.get("/{ticket_id}", response_model_exclude_none=True)
async def poll_queue(
    sale_id: uuid.UUID,
    ticket_id: TicketIdPath,
    customer_id: CustomerIdDep,
    session: SessionDep,
    waiting_room: WaitingRoomDep,
) -> QueueTicket:
    return await waiting_room.poll(session, sale_id, customer_id, ticket_id)
