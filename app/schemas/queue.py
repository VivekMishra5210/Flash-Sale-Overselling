from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel


class QueueStatus(StrEnum):
    WAITING = "WAITING"
    ADMITTED = "ADMITTED"  # reserve now, with `admission_token`
    ADMISSION_EXPIRED = "ADMISSION_EXPIRED"  # join again, at the end
    SOLD_OUT = "SOLD_OUT"  # everything is paid; nothing will come back
    ENDED = "ENDED"


class QueueTicket(BaseModel):
    ticket_id: str
    status: QueueStatus
    # From 1. Empty before the start: until then others may still come in ahead.
    position: int | None = None
    # WAITING only: when to ask again. Asking earlier brings nothing.
    poll_after_ms: int | None = None
    detail: str | None = None
    # ADMITTED only. Send it as X-Admission-Token.
    admission_token: str | None = None
    admission_expires_at: datetime | None = None
