"""Declarative base with a constraint naming convention.

Without a convention, Postgres invents constraint names (e.g. `orders_reservation_id_key`), and
Alembic cannot reliably find them later to drop or alter them. Setting it before the first
migration means every constraint has a predictable name from day one.
"""

from enum import StrEnum

from sqlalchemy import MetaData
from sqlalchemy.orm import DeclarativeBase

NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


def one_of(column: str, values: type[StrEnum]) -> str:
    """SQL for a CHECK restricting a text column to an enum's values. Text + CHECK rather than a
    Postgres ENUM type: adding or removing a value is an ordinary constraint change."""
    return f"{column} IN ({', '.join(repr(v.value) for v in values)})"
