"""problem+json shape, without Postgres/Redis: a minimal app with the same error handling."""

import logging
from collections.abc import AsyncIterator

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from app.core.errors import PROBLEM_JSON, AppError, install_error_handlers
from app.core.logging import RequestContextMiddleware, configure_logging

SECRET = "s3cr3t-connection-string"


def _build_app() -> FastAPI:
    configure_logging("INFO", json_logs=True)
    app = FastAPI()
    install_error_handlers(app)
    app.add_middleware(RequestContextMiddleware)

    @app.get("/app-error")
    async def app_error() -> None:
        raise AppError(
            code="SALE_SOLD_OUT",
            status=409,
            title="Sale sold out",
            detail="No units left",
            extensions={"sale_id": "abc"},
        )

    @app.get("/boom")
    async def boom() -> None:
        raise RuntimeError(f"database password is {SECRET}")

    @app.get("/typed")
    async def typed(quantity: int) -> dict[str, int]:
        return {"quantity": quantity}

    return app


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    transport = ASGITransport(app=_build_app())
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


async def test_app_error_is_problem_json(client: AsyncClient) -> None:
    response = await client.get("/app-error", headers={"X-Request-ID": "req-1"})

    assert response.status_code == 409
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json() == {
        "type": "urn:flashguard:problem:SALE_SOLD_OUT",
        "title": "Sale sold out",
        "status": 409,
        "detail": "No units left",
        "instance": "/app-error",
        "code": "SALE_SOLD_OUT",
        "request_id": "req-1",
        "sale_id": "abc",
    }


async def test_unhandled_error_is_500_without_details(
    client: AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.ERROR):
        response = await client.get("/boom")

    assert response.status_code == 500
    assert response.headers["content-type"] == PROBLEM_JSON
    body = response.json()
    assert body["code"] == "INTERNAL_ERROR"
    assert body["title"] == "Internal Server Error"
    assert "detail" not in body
    # Nothing about the exception reaches the client...
    assert SECRET not in response.text
    assert "RuntimeError" not in response.text
    assert "Traceback" not in response.text
    # ...the response is still traceable...
    assert body["request_id"] == response.headers["x-request-id"]
    # ...and the stack trace is in the log.
    logged = [r.exc_info[1] for r in caplog.records if isinstance(r.exc_info, tuple)]
    assert any(isinstance(exc, RuntimeError) for exc in logged), "traceback was not logged"


async def test_validation_error_is_422_and_does_not_echo_input(client: AsyncClient) -> None:
    response = await client.get("/typed", params={"quantity": SECRET})

    assert response.status_code == 422
    assert response.headers["content-type"] == PROBLEM_JSON
    body = response.json()
    assert body["code"] == "VALIDATION_ERROR"
    assert body["errors"][0]["loc"] == ["query", "quantity"]
    assert set(body["errors"][0]) == {"loc", "msg", "type"}
    assert SECRET not in response.text


async def test_unknown_route_is_404_problem(client: AsyncClient) -> None:
    response = await client.get("/nope")
    assert response.status_code == 404
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["code"] == "NOT_FOUND"


async def test_wrong_method_is_405_and_keeps_allow_header(client: AsyncClient) -> None:
    response = await client.post("/typed")
    assert response.status_code == 405
    assert response.json()["code"] == "METHOD_NOT_ALLOWED"
    assert response.headers["allow"] == "GET"
