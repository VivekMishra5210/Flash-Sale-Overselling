"""The second net against mixing up merchants (ADR-0008). The first is the `tenant_id` filter that
every query writes itself.

A session refuses to touch merchants' tables until it knows for whom it works:
- `one_merchant(session, tenant_id)`: SELECT, UPDATE and DELETE get `tenant_id = ...` added to every
  such table, subqueries included. What cannot be filtered is refused: raw SQL, `Model.__table__`,
  aliases, bulk updates.
- `all_merchants(session)`, or a sessionmaker made for `every_merchant`: no filter. For
  workers, admin and tools, and for finding out whose sale a buyer means.

Not covered: the values of an INSERT (except for objects added to the session), and what a caller
does with a connection of its own.
"""

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from functools import lru_cache
from typing import Any, Final

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import (
    LoaderCriteriaOption,
    ORMExecuteState,
    Session,
    UOWTransaction,
    with_loader_criteria,
)
from sqlalchemy.sql import visitors

from app.db.models import Base

SCOPE: Final = "merchant_scope"
ALL_MERCHANTS: Final = "all merchants"

# Table name -> model, for every table that belongs to merchants.
_MODELS: Final[dict[str, Any]] = {
    mapper.local_table.name: mapper.class_  # type: ignore[attr-defined]
    for mapper in Base.registry.mappers
    if "tenant_id" in mapper.columns
}
MERCHANT_TABLES: Final = frozenset(_MODELS)


class MerchantScopeError(RuntimeError):
    """A bug in our code, so it becomes a 500: the query was not sent."""


class MerchantSession(Session):
    """What the filter cannot see must not be used by accident."""

    def connection(self, *args: Any, **kwargs: Any) -> Any:
        self._require_all_merchants("Session.connection()")
        return super().connection(*args, **kwargs)

    def bulk_save_objects(self, *args: Any, **kwargs: Any) -> None:
        self._require_all_merchants("bulk_save_objects()")
        super().bulk_save_objects(*args, **kwargs)

    def bulk_insert_mappings(self, *args: Any, **kwargs: Any) -> None:
        self._require_all_merchants("bulk_insert_mappings()")
        super().bulk_insert_mappings(*args, **kwargs)

    def bulk_update_mappings(self, *args: Any, **kwargs: Any) -> None:
        self._require_all_merchants("bulk_update_mappings()")
        super().bulk_update_mappings(*args, **kwargs)

    def _require_all_merchants(self, what: str) -> None:
        if self.info.get(SCOPE) is not ALL_MERCHANTS:
            raise MerchantScopeError(f"{what} cannot be limited to one merchant")


def limit_to(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    """For the rest of the session: the merchant whose API key was checked."""
    session.info[SCOPE] = tenant_id


def allow_all_merchants(session: AsyncSession) -> None:
    """For the rest of the session: admin routes."""
    session.info[SCOPE] = ALL_MERCHANTS


@contextmanager
def one_merchant(session: AsyncSession, tenant_id: uuid.UUID) -> Iterator[None]:
    with _scope(session, tenant_id):
        yield


@contextmanager
def all_merchants(session: AsyncSession) -> Iterator[None]:
    with _scope(session, ALL_MERCHANTS):
        yield


@contextmanager
def _scope(session: AsyncSession, scope: uuid.UUID | str) -> Iterator[None]:
    before = session.info.get(SCOPE)
    session.info[SCOPE] = scope
    try:
        yield
    finally:
        session.info[SCOPE] = before


@event.listens_for(MerchantSession, "do_orm_execute")
def _filter(state: ORMExecuteState) -> None:
    scope = state.session.info.get(SCOPE)
    if scope is ALL_MERCHANTS:
        return
    filtered = _merchant_tables(state)
    if not filtered:
        return
    if scope is None:
        raise MerchantScopeError(f"no merchant set for a query on {', '.join(sorted(filtered))}")
    if state.is_insert:
        return
    if state.is_update and isinstance(state.parameters, list):
        raise MerchantScopeError("a bulk update by primary key cannot be limited to one merchant")
    state.statement = state.statement.options(*(_only(table, scope) for table in filtered))


@lru_cache(maxsize=4096)
def _only(table: str, tenant_id: uuid.UUID) -> LoaderCriteriaOption:
    """Remembered, because it is needed for every query of every buyer."""
    model = _MODELS[table]
    return with_loader_criteria(model, model.tenant_id == tenant_id)


def _merchant_tables(state: ORMExecuteState) -> set[str]:
    """The merchants' tables in the statement. Raises if one of them cannot be filtered: SQLAlchemy
    adds conditions only to mapped classes, not to text and plain tables."""
    mapped: set[str] = set()
    plain: set[str | None] = set()
    statement: Any = state.statement
    node: Any
    for node in visitors.iterate(statement):
        kind = node.__visit_name__
        if kind == "textclause":
            raise MerchantScopeError("raw SQL cannot be limited to one merchant")
        if kind not in ("table", "column"):
            continue
        table = node if kind == "table" else node.table
        entity = node._annotations.get("parententity")
        if entity is None:
            plain.add(getattr(table, "name", None))
        elif entity.is_aliased_class:
            raise MerchantScopeError(f"an alias of {entity.mapper.local_table.name}")
        else:
            mapped.add(entity.mapper.local_table.name)
    # A mapped class also shows its plain table, so only a table without its class is a problem.
    # If a statement uses both for the same table, only the mapped one is filtered.
    if unmapped := MERCHANT_TABLES & (plain - mapped):
        raise MerchantScopeError(f"plain table {', '.join(sorted(unmapped))}")
    return mapped & MERCHANT_TABLES


@event.listens_for(MerchantSession, "before_flush")
def _check_objects(session: Session, _context: UOWTransaction, _instances: Any) -> None:
    scope = session.info.get(SCOPE)
    if scope is ALL_MERCHANTS:
        return
    for changed in (*session.new, *session.dirty, *session.deleted):
        if type(changed).__table__.name in MERCHANT_TABLES and changed.tenant_id != scope:
            raise MerchantScopeError(f"{type(changed).__name__} of another merchant, or none set")
