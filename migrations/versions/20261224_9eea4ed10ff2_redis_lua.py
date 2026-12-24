"""redis lua

Revision ID: 9eea4ed10ff2
Revises: b3eef02893ad
Create Date: 2026-12-24 21:00:47.690386+00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "9eea4ed10ff2"
down_revision: str | Sequence[str] | None = "b3eef02893ad"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # The unique index also serves lookups by reservation_id, so it replaces the plain one.
    op.add_column("idempotency_keys", sa.Column("reservation_id", sa.Uuid(), nullable=True))
    op.drop_index(op.f("ix_inventory_ledger_reservation_id"), table_name="inventory_ledger")
    op.create_index(
        "uq_inventory_ledger_reservation_id_event_type",
        "inventory_ledger",
        ["reservation_id", "event_type"],
        unique=True,
    )
    op.add_column("sales", sa.Column("stock_epoch", sa.Uuid(), nullable=True))


def downgrade() -> None:
    op.drop_column("sales", "stock_epoch")
    op.drop_index("uq_inventory_ledger_reservation_id_event_type", table_name="inventory_ledger")
    op.create_index(
        op.f("ix_inventory_ledger_reservation_id"),
        "inventory_ledger",
        ["reservation_id"],
        unique=False,
    )
    op.drop_column("idempotency_keys", "reservation_id")
