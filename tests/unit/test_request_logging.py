import logging

import pytest
from fastapi import FastAPI, Response
from httpx import ASGITransport, AsyncClient

from app.core.logging import RequestContextMiddleware, configure_logging


@pytest.mark.parametrize(
    ("path", "status", "level"),
    [
        ("/healthz", 200, logging.DEBUG),
        ("/readyz", 200, logging.DEBUG),
        ("/healthz", 500, logging.WARNING),
        ("/readyz", 503, logging.WARNING),
        ("/other", 200, logging.INFO),
        ("/other", 503, logging.INFO),
    ],
)
async def test_probe_requests_are_quiet_unless_they_fail(
    caplog: pytest.LogCaptureFixture, path: str, status: int, level: int
) -> None:
    configure_logging("DEBUG", json_logs=True)
    app = FastAPI()
    app.add_middleware(RequestContextMiddleware)

    @app.get(path)
    async def endpoint() -> Response:
        return Response(status_code=status)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.get(path)

    levels = [r.levelno for r in caplog.records if r.name == "app.core.logging"]
    assert levels == [level]
