"""reconcile

Revision ID: e3773c885848
Revises: 9eea4ed10ff2
Create Date: 2026-12-25 12:12:03.940898+00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "e3773c885848"
down_revision: str | Sequence[str] | None = "9eea4ed10ff2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "drift_reports",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("sale_id", sa.Uuid(), nullable=False),
        sa.Column("kind", sa.String(length=20), nullable=False),
        sa.Column("action", sa.String(length=20), nullable=False),
        sa.Column("details", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "action IN ('REPAIRED', 'REPORTED', 'DISMISSED')",
            name=op.f("ck_drift_reports_action_valid"),
        ),
        sa.CheckConstraint(
            "kind IN ('STOCK_MISSING', 'REDIS_BEHIND', 'COUNTERS', 'RESERVATIONS', "
            "'SALE_STATUS', 'OVERSOLD')",
            name=op.f("ck_drift_reports_kind_valid"),
        ),
        sa.ForeignKeyConstraint(
            ["sale_id"], ["sales.id"], name=op.f("fk_drift_reports_sale_id_sales")
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], name=op.f("fk_drift_reports_tenant_id_tenants")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_drift_reports")),
    )
    op.create_index(op.f("ix_drift_reports_sale_id"), "drift_reports", ["sale_id"], unique=False)
    op.create_table(
        "stream_positions",
        sa.Column("epoch", sa.Uuid(), nullable=False),
        sa.Column("sale_id", sa.Uuid(), nullable=False),
        sa.Column("last_entry_id", sa.String(length=50), server_default="0-0", nullable=False),
        sa.Column("checked_run_id", sa.String(length=64), nullable=True),
        sa.Column("checked_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["sale_id"], ["sales.id"], name=op.f("fk_stream_positions_sale_id_sales")
        ),
        sa.PrimaryKeyConstraint("epoch", name=op.f("pk_stream_positions")),
    )
    op.create_index(
        op.f("ix_stream_positions_sale_id"), "stream_positions", ["sale_id"], unique=False
    )
    op.create_index(
        "ix_idempotency_keys_reservation_id",
        "idempotency_keys",
        ["reservation_id"],
        unique=False,
        postgresql_where=sa.text("reservation_id IS NOT NULL"),
    )
    op.add_column(
        "orders", sa.Column("provider_checked_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column("orders", sa.Column("review_reason", sa.String(length=40), nullable=True))
    # Autogenerate does not see CHECK constraints on existing tables.
    op.create_check_constraint(
        op.f("ck_orders_review_reason_valid"),
        "orders",
        "review_reason IS NULL OR review_reason IN ("
        "'sold_without_payment', 'provider_silent', 'no_payment_found')",
    )
    op.create_index(
        "ix_orders_unsettled",
        "orders",
        ["created_at"],
        unique=False,
        postgresql_where=sa.text(
            "status IN ('PENDING_PAYMENT', 'FAILED') AND review_reason IS NULL"
        ),
    )
    op.add_column("sales", sa.Column("stock_paused_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("sales", "stock_paused_at")
    op.drop_index(
        "ix_orders_unsettled",
        table_name="orders",
        postgresql_where=sa.text(
            "status IN ('PENDING_PAYMENT', 'FAILED') AND review_reason IS NULL"
        ),
    )
    op.drop_column("orders", "review_reason")
    op.drop_column("orders", "provider_checked_at")
    op.drop_index(
        "ix_idempotency_keys_reservation_id",
        table_name="idempotency_keys",
        postgresql_where=sa.text("reservation_id IS NOT NULL"),
    )
    op.drop_index(op.f("ix_stream_positions_sale_id"), table_name="stream_positions")
    op.drop_table("stream_positions")
    op.drop_index(op.f("ix_drift_reports_sale_id"), table_name="drift_reports")
    op.drop_table("drift_reports")
