"""RFC 9457 problem+json errors.

Every error response has the same shape:
    {"type", "title", "status", "detail"?, "instance", "code", "request_id", ...extensions}
`code` is the stable, machine-readable identifier clients branch on; `title`/`detail` are for humans
and may change.
"""

import uuid
from collections.abc import Mapping
from http import HTTPStatus
from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

PROBLEM_JSON = "application/problem+json"

# `type` is a URI that identifies the problem kind. A URN is valid, unambiguous and is not
# expected to be dereferenced (RFC 9457 §3.1.1 allows non-resolvable type URIs).
_TYPE_PREFIX = "urn:flashguard:problem:"

_HTTP_STATUS_CODES: dict[int, str] = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "CONFLICT",
    413: "PAYLOAD_TOO_LARGE",
    415: "UNSUPPORTED_MEDIA_TYPE",
    429: "TOO_MANY_REQUESTS",
}


class AppError(Exception):
    """Base for every expected, client-visible error raised by services or routes."""

    def __init__(
        self,
        *,
        code: str,
        status: int,
        title: str,
        detail: str | None = None,
        extensions: dict[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(detail or title)
        self.code = code
        self.status = status
        self.title = title
        self.detail = detail
        self.extensions = extensions or {}
        self.headers = headers


def sale_not_found(sale_id: uuid.UUID) -> AppError:
    return AppError(
        code="SALE_NOT_FOUND", status=404, title="Sale not found", detail=f"No sale {sale_id}."
    )


class Rejection(AppError):
    """A final "no" (such as sold out), stored and replayed for the same Idempotency-Key. Use a
    plain AppError when trying the same request again may succeed."""


def problem_response(
    *,
    status: int,
    code: str,
    title: str,
    detail: str | None = None,
    instance: str | None = None,
    extensions: dict[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    body: dict[str, Any] = {
        "type": _TYPE_PREFIX + code,
        "title": title,
        "status": status,
    }
    if detail is not None:
        body["detail"] = detail
    if instance is not None:
        body["instance"] = instance
    body["code"] = code
    request_id = structlog.contextvars.get_contextvars().get("request_id")
    if request_id is not None:
        body["request_id"] = request_id
    if extensions:
        body.update(extensions)
    return JSONResponse(body, status_code=status, media_type=PROBLEM_JSON, headers=headers)


def internal_error_response(instance: str | None = None) -> JSONResponse:
    """The only 500 body clients ever see: no exception text, no stack trace."""
    return problem_response(
        status=500,
        code="INTERNAL_ERROR",
        title="Internal Server Error",
        instance=instance,
    )


async def _app_error_handler(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, AppError)
    return problem_response(
        status=exc.status,
        code=exc.code,
        title=exc.title,
        detail=exc.detail,
        instance=request.url.path,
        extensions=exc.extensions,
        headers=exc.headers,
    )


async def _http_error_handler(request: Request, exc: Exception) -> JSONResponse:
    # Starlette's HTTPException also covers routing errors (unknown path → 404, wrong verb → 405).
    assert isinstance(exc, StarletteHTTPException)
    status = exc.status_code
    phrase = HTTPStatus(status).phrase
    return problem_response(
        status=status,
        code=_HTTP_STATUS_CODES.get(status, f"HTTP_{status}"),
        title=phrase,
        detail=exc.detail if exc.detail != phrase else None,
        instance=request.url.path,
        headers=exc.headers,  # keeps e.g. `Allow` on 405
    )


async def _validation_error_handler(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, RequestValidationError)
    # Only location, message and type: echoing `input` back could leak secrets sent by mistake.
    errors = [
        {"loc": list(err.get("loc", ())), "msg": err.get("msg", ""), "type": err.get("type", "")}
        for err in exc.errors()
    ]
    return problem_response(
        status=422,
        code="VALIDATION_ERROR",
        title="Request validation failed",
        instance=request.url.path,
        extensions={"errors": errors},
    )


def install_error_handlers(app: FastAPI) -> None:
    """Register problem+json handlers. Unhandled exceptions are turned into a 500 by
    `RequestContextMiddleware` (see app/core/logging.py) so the response keeps `X-Request-ID`."""
    app.add_exception_handler(AppError, _app_error_handler)
    app.add_exception_handler(StarletteHTTPException, _http_error_handler)
    app.add_exception_handler(RequestValidationError, _validation_error_handler)
