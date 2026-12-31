"""Merchant A can neither see nor change anything of merchant B (ADR-0008).

Two nets: the filter in every query, and the session that adds it again. Both are tested alone, so
that one cannot hide a hole in the other.
"""

import re
import uuid
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from httpx import AsyncClient, Response
from sqlalchemy import delete, exists, func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from app.api import deps
from app.config import Settings
from app.core.errors import AppError
from app.core.security import hash_api_key
from app.db.merchant import (
    MERCHANT_TABLES,
    MerchantScopeError,
    all_merchants,
    allow_all_merchants,
    one_merchant,
)
from app.db.models import Base, Inventory, Order, Product, Reservation, Sale, SaleStatus, Tenant
from app.db.session import create_engine, create_sessionmaker
from app.main import create_app
from app.services import sales
from tests.conftest import SaleFactory
from tests.routes import EVERY_ROUTE, MERCHANT

Sessions = async_sessionmaker[AsyncSession]


# --- Every route ---


def routes_of(app: FastAPI) -> set[str]:
    return {
        f"{method} {route.path}"
        for route in iter_route_contexts(app.routes)
        for method in (route.methods or {"MOUNT"})
        if method != "HEAD"
    }


def test_every_route_is_classified(settings: Settings) -> None:
    app = create_app(settings.model_copy(update={"environment": "dev"}))
    assert routes_of(app) == EVERY_ROUTE

    @app.get("/v1/forgotten")
    async def forgotten() -> None: ...

    assert routes_of(app) - EVERY_ROUTE == {"GET /v1/forgotten"}  # so the check above would fail


@pytest.fixture
async def shops(sessionmaker: Sessions, make_sale: SaleFactory) -> dict[str, dict[str, Any]]:
    """Two merchants, each with a product, a sale and a reservation."""
    result = {}
    for name in "AB":
        sale_id, key = await make_sale(), f"fg_{uuid.uuid4().hex}"
        async with sessionmaker() as session, session.begin():
            sale = (await session.execute(select(Sale).where(Sale.id == sale_id))).scalar_one()
            await session.execute(
                update(Tenant)
                .where(Tenant.id == sale.tenant_id)
                .values(api_key_hash=hash_api_key(key))
            )
            await session.execute(
                insert(Reservation).values(
                    id=uuid.uuid4(), tenant_id=sale.tenant_id, sale_id=sale_id, customer_id="c",
                    quantity=1, status="HELD", expires_at=func.now(),
                )
            )  # fmt: skip
        result[name] = {
            "tenant": sale.tenant_id,
            "sale": sale_id,
            "product": sale.product_id,
            "headers": {"X-API-Key": key},
        }
    return result


def requests_for(shop: dict[str, Any]) -> dict[str, tuple[str, dict[str, Any]]]:
    """For each merchant route: a request about `shop`'s things."""
    product = {"sku": "sku", "name": "n", "price_paise": 1}
    new_sale = {
        "product_id": str(shop["product"]),
        "total_units": 5,
        "per_customer_limit": 1,
        "starts_at": "2099-01-01T00:00:00Z",
        "ends_at": "2099-01-01T01:00:00Z",
    }
    return {
        "POST /v1/products": ("/v1/products", {"json": product}),
        "GET /v1/products/{product_id}": (f"/v1/products/{shop['product']}", {}),
        "POST /v1/sales": ("/v1/sales", {"json": new_sale}),
        "GET /v1/sales/{sale_id}": (f"/v1/sales/{shop['sale']}", {}),
        "GET /v1/sales/{sale_id}/stats": (f"/v1/sales/{shop['sale']}/stats", {}),
    }  # fmt: skip


def comparable(response: Response, ids: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    body = response.json()
    body.pop("request_id", None)
    for value in (ids["product"], ids["sale"]):
        body = {k: str(v).replace(str(value), "<id>") for k, v in body.items()}
    return response.status_code, body


@pytest.mark.parametrize("second_net", [True, False], ids=["both nets", "only the queries"])
async def test_another_merchants_things_do_not_exist(
    client: AsyncClient,
    sessionmaker: Sessions,
    shops: dict[str, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    second_net: bool,
) -> None:
    if not second_net:
        monkeypatch.setattr(deps, "limit_to", lambda session, _tenant: allow_all_merchants(session))
    a, b = shops["A"], shops["B"]
    nowhere = {"product": uuid.uuid4(), "sale": uuid.uuid4()}
    assert requests_for(b).keys() == MERCHANT, "a merchant route without a test"

    async def counts() -> list[int]:
        async with sessionmaker() as session:
            return [
                await session.scalar(
                    select(func.count()).select_from(model).where(model.tenant_id == b["tenant"])
                )
                or 0
                for model in (Product, Sale, Inventory, Reservation)
            ]

    before = await counts()
    for route, (path, body) in requests_for(b).items():
        method = route.split()[0]
        answer = await client.request(method, path, headers=a["headers"], **body)
        if route == "POST /v1/products":  # names nothing of B: A's own product, or A's own conflict
            assert answer.status_code == 409  # A has this SKU itself
            continue
        assert answer.status_code == 404, route
        # Exactly the answer for an id that never existed.
        missing_path, missing_body = requests_for(nowhere)[route]
        missing = await client.request(method, missing_path, headers=a["headers"], **missing_body)
        assert comparable(answer, b) == comparable(missing, nowhere), route
        # And the request itself was a good one.
        own_path, own_body = requests_for(a)[route]
        own = await client.request(method, own_path, headers=a["headers"], **own_body)
        assert own.is_success, route
    assert await counts() == before


async def test_an_api_key_limits_the_session_to_its_merchant(
    client: AsyncClient, shops: dict[str, dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A query that forgot its own filter must not see another merchant's sale."""

    async def forgot(session: AsyncSession, _tenant: uuid.UUID, sale_id: uuid.UUID) -> Sale:
        async with session.begin():
            sale = await session.scalar(select(Sale).where(Sale.id == sale_id))
        if sale is None:
            raise AppError(code="SALE_NOT_FOUND", status=404, title="Sale not found")
        return sale

    monkeypatch.setattr(sales, "get_sale", forgot)
    headers = shops["A"]["headers"]
    own = await client.get(f"/v1/sales/{shops['A']['sale']}", headers=headers)
    assert own.status_code == 200
    other = await client.get(f"/v1/sales/{shops['B']['sale']}", headers=headers)
    assert other.status_code == 404


# --- The second net alone ---


@pytest.fixture
async def strict(settings: Settings) -> AsyncIterator[AsyncSession]:
    """A session as the API has it, before anybody said whose data it is for."""
    engine = create_engine(settings.database_url, pool_size=1)
    async with create_sessionmaker(engine)() as session:
        yield session
    await engine.dispose()


SALES: Any = Sale.__table__
RESERVATIONS: Any = Reservation.__table__

FORGOTTEN: dict[str, Callable[[], Any]] = {
    "select": lambda: select(Sale.tenant_id),
    "select a model": lambda: select(Sale),
    "count": lambda: select(func.count()).select_from(Reservation),
    "join": lambda: select(Sale.id).join(Inventory, Inventory.sale_id == Sale.id),
    "subquery": lambda: select(func.now()).where(select(Sale.id).exists()),
    "update": lambda: update(Sale).values(status=SaleStatus.ENDED),
    "delete": lambda: delete(Reservation),
    "insert": lambda: insert(Product).values(sku="x"),
}
UNFILTERABLE: dict[str, Callable[[], Any]] = {
    "raw SQL": lambda: text("SELECT * FROM sales"),
    "raw update": lambda: text("UPDATE sales SET status = 'ENDED'"),
    "raw SQL inside a query": lambda: select(Sale.id).where(text("1 = 1")),
    "plain table": lambda: select(Sale.__table__),
    "plain table inside a query": lambda: select(Sale.id).where(
        Sale.product_id.in_(select(Product.__table__.c.id))
    ),
    "update of a plain table": lambda: update(SALES).values(status="ENDED"),
    "delete from a plain table": lambda: delete(RESERVATIONS),
    "alias": lambda: select(aliased(Sale).id),
}


@pytest.mark.parametrize("name", [*FORGOTTEN, *UNFILTERABLE])
async def test_without_a_merchant_every_query_is_refused(strict: AsyncSession, name: str) -> None:
    async with strict.begin():
        with pytest.raises(MerchantScopeError):
            await strict.execute((FORGOTTEN | UNFILTERABLE)[name]())
        assert await strict.scalar(select(func.count()).select_from(Tenant)) is not None


@pytest.mark.parametrize("name", UNFILTERABLE)
async def test_what_cannot_be_filtered_is_refused(strict: AsyncSession, name: str) -> None:
    async with strict.begin():
        with one_merchant(strict, uuid.uuid4()), pytest.raises(MerchantScopeError):
            await strict.execute(UNFILTERABLE[name]())


async def test_other_ways_around_the_filter_are_refused(
    strict: AsyncSession, shops: dict[str, dict[str, Any]]
) -> None:
    a, b = shops["A"], shops["B"]
    for scope in (None, a["tenant"]):
        strict.info["merchant_scope"] = scope
        with pytest.raises(MerchantScopeError):
            await strict.connection()
        with pytest.raises(MerchantScopeError):
            await strict.execute(update(Sale), [{"id": b["sale"], "status": "ENDED"}])
        for method, rows in (
            ("bulk_update_mappings", (Sale, [{"id": b["sale"], "status": "ENDED"}])),
            ("bulk_insert_mappings", (Sale, [{"id": uuid.uuid4()}])),
            ("bulk_save_objects", ([Product(id=uuid.uuid4())],)),
        ):
            with pytest.raises(MerchantScopeError):
                getattr(strict.sync_session, method)(*rows)
        await strict.rollback()


async def test_queries_without_a_filter_see_and_change_one_merchant(
    strict: AsyncSession, sessionmaker: Sessions, shops: dict[str, dict[str, Any]]
) -> None:
    a, b = shops["A"], shops["B"]
    async with strict.begin():
        with one_merchant(strict, a["tenant"]):
            assert set(await strict.scalars(select(Sale.tenant_id))) == {a["tenant"]}
            assert [sale.id for sale in await strict.scalars(select(Sale))] == [a["sale"]]
            assert await strict.scalar(select(func.count()).select_from(Reservation)) == 1
            assert await strict.scalar(select(func.count()).where(Reservation.quantity > 0)) == 1
            joined = select(Sale.id).join(Inventory, Inventory.sale_id == Sale.id)
            assert (await strict.scalars(joined)).all() == [a["sale"]]
            theirs = select(Sale.id).where(Sale.id == b["sale"])
            assert await strict.scalar(select(theirs.exists())) is False
            assert await strict.scalar(select(exists().where(Sale.id == b["sale"]))) is False
            assert await strict.get(Sale, b["sale"]) is None
            in_cte = theirs.cte("found")
            assert await strict.scalar(select(func.count()).select_from(in_cte)) == 0
            await strict.execute(update(Sale).values(hold_ttl_seconds=77))
            await strict.execute(delete(Reservation))
        # Outside the block nothing is left of it.
        with pytest.raises(MerchantScopeError):
            await strict.execute(select(Sale.id))

    async with sessionmaker() as session:
        for shop, ttl, reservations in ((a, 77, 0), (b, 300, 1)):
            assert (
                await session.scalar(select(Sale.hold_ttl_seconds).where(Sale.id == shop["sale"]))
                == ttl
            )
            assert await session.scalar(
                select(func.count()).where(Reservation.sale_id == shop["sale"])
            ) == reservations  # fmt: skip


async def test_objects_of_another_merchant_are_not_saved(
    strict: AsyncSession, shops: dict[str, dict[str, Any]]
) -> None:
    a, b = shops["A"], shops["B"]
    new = {"id": uuid.uuid4(), "tenant_id": b["tenant"], "sku": "s", "name": "n", "price_paise": 1}
    with one_merchant(strict, a["tenant"]):
        strict.add(Product(**new))
        with pytest.raises(MerchantScopeError):
            await strict.flush()
        await strict.rollback()
        with all_merchants(strict):
            theirs = (await strict.scalars(select(Sale).where(Sale.id == b["sale"]))).one()
        theirs.status = SaleStatus.ENDED
        with pytest.raises(MerchantScopeError):
            await strict.flush()
        await strict.rollback()


# --- Nothing can forget it silently ---


def test_every_table_belongs_to_merchants_or_is_a_known_exception() -> None:
    assert set(Base.metadata.tables) - MERCHANT_TABLES == {
        "tenants",
        "processed_webhooks",  # event ids of the payment provider
        "stream_positions",  # how far a stock epoch has been applied; only workers use it
    }
    assert Order.__tablename__ in MERCHANT_TABLES


def test_only_workers_and_tools_see_every_merchant() -> None:
    """Opting out is a decision, so each place is listed here."""
    root = Path(__file__).parents[2]
    found: dict[str, set[str]] = {}
    for pattern in (r"every_merchant=True", r"\bAsyncSession\(", r"\bevery_merchant_session\(",
                    r"\ballow_all_merchants\(", r"with all_merchants\("):  # fmt: skip
        found[pattern] = {
            str(path.relative_to(root))
            for folder in ("app", "workers", "scripts", "benchmark")
            for path in (root / folder).rglob("*.py")
            if any(
                re.search(pattern, line) and not re.match(r"\s*(def|class) ", line)
                for line in path.read_text().splitlines()
            )
        }
    assert found == {
        r"every_merchant=True": {
            "workers/common.py", "scripts/seed.py", "benchmark/burst.py", "benchmark/invariant.py",
            "benchmark/chaos.py", "benchmark/run_all.py", "benchmark/scale.py",
            "benchmark/waiting_room.py",
        },
        r"\bAsyncSession\(": {"app/db/session.py"},
        r"\bevery_merchant_session\(": {"app/services/reconcile.py"},
        r"\ballow_all_merchants\(": {"app/api/deps.py"},  # require_admin
        # To find out whose sale, reservation or order it is.
        r"with all_merchants\(": {
            "app/services/checkout.py", "app/services/orders.py", "app/services/reservations.py",
            "app/services/payments/webhooks.py", "app/services/waiting_room.py",
        },
    }  # fmt: skip
