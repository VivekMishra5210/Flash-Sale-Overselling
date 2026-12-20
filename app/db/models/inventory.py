import uuid

from sqlalchemy import CheckConstraint, ForeignKey, text
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base


class Inventory(Base):
    """Counters for one sale. The CHECKs back up I3 (never negative). They cannot catch the naive
    strategy's oversell: its lost updates leave a row that still looks valid."""

    __tablename__ = "inventory"
    __table_args__ = (
        CheckConstraint("available >= 0", name="available_non_negative"),
        CheckConstraint("held >= 0", name="held_non_negative"),
        CheckConstraint("sold >= 0", name="sold_non_negative"),
    )

    sale_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales.id"), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    available: Mapped[int]
    held: Mapped[int] = mapped_column(server_default=text("0"))
    sold: Mapped[int] = mapped_column(server_default=text("0"))
    # Checked by the optimistic strategy; incremented by its reserve and by every returned hold.
    version: Mapped[int] = mapped_column(server_default=text("0"))
