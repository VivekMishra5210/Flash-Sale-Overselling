"""SQLAlchemy models. Import every model module here so `Base.metadata` is complete for Alembic."""

from app.db.models.base import Base
from app.db.models.inventory import Inventory
from app.db.models.product import Product
from app.db.models.reservation import ACTIVE_STATUSES, Reservation, ReservationStatus
from app.db.models.sale import Sale, SaleStatus
from app.db.models.tenant import Tenant

__all__ = [
    "ACTIVE_STATUSES",
    "Base",
    "Inventory",
    "Product",
    "Reservation",
    "ReservationStatus",
    "Sale",
    "SaleStatus",
    "Tenant",
]
