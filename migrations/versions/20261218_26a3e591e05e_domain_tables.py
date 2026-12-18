"""domain tables

Revision ID: 26a3e591e05e
Revises:
Create Date: 2026-12-18 15:39:29.555060+00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "26a3e591e05e"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "tenants",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("api_key_hash", sa.String(length=64), nullable=False),
        sa.Column("rate_limit_per_sec", sa.Integer(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("rate_limit_per_sec > 0", name=op.f("ck_tenants_rate_limit_positive")),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_tenants")),
        sa.UniqueConstraint("api_key_hash", name=op.f("uq_tenants_api_key_hash")),
    )
    op.create_table(
        "products",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("sku", sa.String(length=100), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("price_paise", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("price_paise >= 0", name=op.f("ck_products_price_non_negative")),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], name=op.f("fk_products_tenant_id_tenants")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_products")),
        sa.UniqueConstraint("tenant_id", "sku", name=op.f("uq_products_tenant_id")),
    )
    op.create_table(
        "sales",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("product_id", sa.Uuid(), nullable=False),
        sa.Column("total_units", sa.Integer(), nullable=False),
        sa.Column("per_customer_limit", sa.Integer(), nullable=False),
        sa.Column("hold_ttl_seconds", sa.Integer(), server_default=sa.text("300"), nullable=False),
        sa.Column(
            "waiting_room_enabled", sa.Boolean(), server_default=sa.text("false"), nullable=False
        ),
        sa.Column("admit_rate_per_sec", sa.Integer(), nullable=True),
        sa.Column("starts_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ends_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(length=20), server_default="SCHEDULED", nullable=False),
        sa.CheckConstraint(
            "status IN ('SCHEDULED', 'WARMING', 'LIVE', 'SOLD_OUT', 'ENDED')",
            name=op.f("ck_sales_status_valid"),
        ),
        sa.CheckConstraint(
            "NOT waiting_room_enabled OR coalesce(admit_rate_per_sec, 0) > 0",
            name=op.f("ck_sales_waiting_room_has_rate"),
        ),
        sa.CheckConstraint("ends_at > starts_at", name=op.f("ck_sales_ends_after_start")),
        sa.CheckConstraint("hold_ttl_seconds > 0", name=op.f("ck_sales_hold_ttl_positive")),
        sa.CheckConstraint(
            "per_customer_limit > 0", name=op.f("ck_sales_per_customer_limit_positive")
        ),
        sa.CheckConstraint("total_units > 0", name=op.f("ck_sales_total_units_positive")),
        sa.ForeignKeyConstraint(
            ["product_id"], ["products.id"], name=op.f("fk_sales_product_id_products")
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], name=op.f("fk_sales_tenant_id_tenants")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_sales")),
    )
    op.create_index(op.f("ix_sales_tenant_id"), "sales", ["tenant_id"], unique=False)
    op.create_table(
        "inventory",
        sa.Column("sale_id", sa.Uuid(), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("available", sa.Integer(), nullable=False),
        sa.Column("held", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("sold", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("version", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.CheckConstraint("available >= 0", name=op.f("ck_inventory_available_non_negative")),
        sa.CheckConstraint("held >= 0", name=op.f("ck_inventory_held_non_negative")),
        sa.CheckConstraint("sold >= 0", name=op.f("ck_inventory_sold_non_negative")),
        sa.ForeignKeyConstraint(["sale_id"], ["sales.id"], name=op.f("fk_inventory_sale_id_sales")),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], name=op.f("fk_inventory_tenant_id_tenants")
        ),
        sa.PrimaryKeyConstraint("sale_id", name=op.f("pk_inventory")),
    )
    op.create_table(
        "reservations",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("sale_id", sa.Uuid(), nullable=False),
        sa.Column("customer_id", sa.String(length=128), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('HELD', 'CONFIRMED', 'EXPIRED', 'RELEASED')",
            name=op.f("ck_reservations_status_valid"),
        ),
        sa.CheckConstraint("quantity > 0", name=op.f("ck_reservations_quantity_positive")),
        sa.ForeignKeyConstraint(
            ["sale_id"], ["sales.id"], name=op.f("fk_reservations_sale_id_sales")
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], name=op.f("fk_reservations_tenant_id_tenants")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_reservations")),
    )
    op.create_index(
        "ix_reservations_sale_id_customer_id",
        "reservations",
        ["sale_id", "customer_id"],
        unique=False,
    )
    op.create_index(
        "ix_reservations_status_expires_at", "reservations", ["status", "expires_at"], unique=False
    )


def downgrade() -> None:
    op.drop_index("ix_reservations_status_expires_at", table_name="reservations")
    op.drop_index("ix_reservations_sale_id_customer_id", table_name="reservations")
    op.drop_table("reservations")
    op.drop_table("inventory")
    op.drop_index(op.f("ix_sales_tenant_id"), table_name="sales")
    op.drop_table("sales")
    op.drop_table("products")
    op.drop_table("tenants")
