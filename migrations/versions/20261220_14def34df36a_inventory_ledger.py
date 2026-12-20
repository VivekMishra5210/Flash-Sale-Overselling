"""inventory ledger

Revision ID: 14def34df36a
Revises: 26a3e591e05e
Create Date: 2026-12-20 13:33:50.915202+00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "14def34df36a"
down_revision: str | Sequence[str] | None = "26a3e591e05e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "inventory_ledger",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("sale_id", sa.Uuid(), nullable=False),
        sa.Column("reservation_id", sa.Uuid(), nullable=True),
        sa.Column("event_type", sa.String(length=20), nullable=False),
        sa.Column("delta_available", sa.Integer(), nullable=False),
        sa.Column("delta_held", sa.Integer(), nullable=False),
        sa.Column("delta_sold", sa.Integer(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "event_type IN ('RESERVED', 'RELEASED', 'EXPIRED', 'SOLD', 'ADJUSTED')",
            name=op.f("ck_inventory_ledger_event_type_valid"),
        ),
        sa.CheckConstraint(
            "reservation_id IS NOT NULL OR event_type = 'ADJUSTED'",
            name=op.f("ck_inventory_ledger_reservation_present"),
        ),
        sa.ForeignKeyConstraint(
            ["reservation_id"],
            ["reservations.id"],
            name=op.f("fk_inventory_ledger_reservation_id_reservations"),
        ),
        sa.ForeignKeyConstraint(
            ["sale_id"], ["sales.id"], name=op.f("fk_inventory_ledger_sale_id_sales")
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], name=op.f("fk_inventory_ledger_tenant_id_tenants")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_inventory_ledger")),
    )
    op.create_index(
        op.f("ix_inventory_ledger_reservation_id"),
        "inventory_ledger",
        ["reservation_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_inventory_ledger_sale_id"), "inventory_ledger", ["sale_id"], unique=False
    )
    # Existing sales: carry their current counters forward as one opening row. Their earlier history
    # was never recorded, so inventing RESERVED rows for it would be guessing.
    op.execute(
        """
        INSERT INTO inventory_ledger
            (tenant_id, sale_id, event_type, delta_available, delta_held, delta_sold)
        SELECT tenant_id, sale_id, 'ADJUSTED', available, held, sold FROM inventory
        """
    )


def downgrade() -> None:
    op.drop_index(op.f("ix_inventory_ledger_sale_id"), table_name="inventory_ledger")
    op.drop_index(op.f("ix_inventory_ledger_reservation_id"), table_name="inventory_ledger")
    op.drop_table("inventory_ledger")
