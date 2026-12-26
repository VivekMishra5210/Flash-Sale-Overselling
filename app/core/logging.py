"""structlog setup and the request-context middleware.

Logs are JSON (one object per line) by default; `LOG_JSON=false` switches to a readable console
format for local debugging. Standard-library loggers (uvicorn, sqlalchemy, alembic) are routed
through the same formatter, so every line has the same shape.

`request_id` is stored in structlog's contextvars: anything logged while handling a request
carries it automatically, without passing it around.
"""

import logging
import re
import uuid

import structlog
import structlog.tracebacks
from sqlalchemy.exc import TimeoutError as PoolTimeout
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.errors import internal_error_response
from app.observability.metrics import POOL_TIMEOUTS, clock, observe_request

REQUEST_ID_HEADER = "X-Request-ID"
# Accept a caller's id only if it is short and plain: it ends up in every log line and in a
# response header, so arbitrary input would allow log or header injection.
_VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")

_HANDLER_NAME = "flashguard"

# Polled every few seconds by Compose/orchestrators: successes are DEBUG so they do not bury real
# traffic, failures are WARNING.
_PROBE_PATHS = frozenset({"/healthz", "/readyz"})

# The last part is a buyer's ticket: it proves a place in a queue, so it is not logged. Successful
# polls are DEBUG too: there are thousands of them.
_POLL_PATH = re.compile(r"(/v1/sales/[^/]+/queue/)[^/]+")

logger = structlog.stdlib.get_logger(__name__)


def configure_logging(level: str, json_logs: bool) -> None:
    shared: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
    ]
    renderer: structlog.types.Processor
    if json_logs:
        # Without the local variables of each frame, which structlog adds by default: they can hold
        # provider secrets and buyers' data.
        shared.append(
            structlog.processors.ExceptionRenderer(
                structlog.tracebacks.ExceptionDictTransformer(show_locals=False)
            )
        )
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer()

    structlog.configure(
        processors=[*shared, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared,
        processors=[structlog.stdlib.ProcessorFormatter.remove_processors_meta, renderer],
    )
    handler = logging.StreamHandler()
    handler.set_name(_HANDLER_NAME)
    handler.setFormatter(formatter)
    root = logging.getLogger()
    # Replace only our own handler (safe to call more than once; keeps e.g. pytest's capture).
    root.handlers = [h for h in root.handlers if h.get_name() != _HANDLER_NAME]
    root.addHandler(handler)
    root.setLevel(level)

    # Uvicorn installs its own handlers before it calls the app factory; hand its loggers to the
    # root handler instead. Its access log is replaced by our `http_request` event (which has
    # request_id and duration).
    for name in ("uvicorn", "uvicorn.error"):
        uv_logger = logging.getLogger(name)
        uv_logger.handlers = []
        uv_logger.propagate = True
    access = logging.getLogger("uvicorn.access")
    access.handlers = []
    access.propagate = False


def _request_log_level(path: str, status: int) -> int:
    if path in _PROBE_PATHS:
        return logging.DEBUG if status < 400 else logging.WARNING
    if status < 400 and _POLL_PATH.fullmatch(path):
        return logging.DEBUG
    return logging.INFO


def _loggable(path: str) -> str:
    return _POLL_PATH.sub(r"\1<ticket>", path)


class RequestContextMiddleware:
    """Pure ASGI middleware (not `BaseHTTPMiddleware`, which runs the endpoint in a separate task
    and has known contextvar and streaming problems). Per HTTP request it:

    1. takes `X-Request-ID` from the caller if valid, else generates a uuid4;
    2. binds it to structlog contextvars and echoes it in the response header;
    3. logs one `http_request` line with status and duration, and adds both to the metrics;
    4. turns any unhandled exception into a problem+json 500 (stack trace logged, never returned).

    Step 4 lives here rather than in a FastAPI `Exception` handler because Starlette runs that
    handler in its outermost middleware, outside this one, so the 500 would lose `X-Request-ID`.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        incoming = Headers(scope=scope).get(REQUEST_ID_HEADER)
        if incoming is not None and _VALID_REQUEST_ID.match(incoming):
            request_id = incoming
        else:
            request_id = str(uuid.uuid4())

        # Each request runs in its own task with its own context copy, so clearing here only
        # drops anything inherited from the connection, never another request's values.
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(request_id=request_id)

        status_code = 500
        response_started = False

        async def send_with_request_id(message: Message) -> None:
            nonlocal status_code, response_started
            if message["type"] == "http.response.start":
                response_started = True
                status_code = message["status"]
                MutableHeaders(scope=message).append(REQUEST_ID_HEADER, request_id)
            await send(message)

        start = clock()
        try:
            await self.app(scope, receive, send_with_request_id)
        except Exception as exc:
            if isinstance(exc, PoolTimeout):
                POOL_TIMEOUTS.inc()
            logger.exception(
                "unhandled_error", method=scope["method"], path=_loggable(scope["path"])
            )
            if response_started:
                # Headers are already on the wire; nothing valid can be sent. Let the server
                # close the connection.
                raise
            response = internal_error_response(instance=scope["path"])
            await response(scope, receive, send_with_request_id)
        finally:
            seconds = clock() - start
            observe_request(scope, status_code, seconds)
            logger.log(
                _request_log_level(scope["path"], status_code),
                "http_request",
                method=scope["method"],
                path=_loggable(scope["path"]),
                status=status_code,
                duration_ms=round(seconds * 1000, 2),
            )
