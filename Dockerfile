# syntax=docker/dockerfile:1

# ---- build stage: resolve and install locked dependencies into /app/.venv ----
FROM python:3.12-slim-bookworm AS builder
COPY --from=ghcr.io/astral-sh/uv:0.13.17 /uv /bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv

WORKDIR /app
# Dependencies first, in their own layer: code changes do not reinstall them.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --no-dev --no-install-project

# ---- runtime stage: same Python base (the venv's interpreter path must match), no uv, non-root ----
FROM python:3.12-slim-bookworm

RUN groupadd --system app && useradd --system --gid app --no-create-home app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
COPY alembic.ini ./
COPY migrations ./migrations
COPY app ./app
COPY workers ./workers

USER app
EXPOSE 8000

# --workers 1 always: in-process state (e.g. the local_lock strategy) depends on it, and scaling
# is done with container replicas (docs/decisions, D11).
# On SIGTERM: for 3 s it goes on answering but closes each connection afterwards, so that nginx moves
# away; then it finishes what is running (5 s). Together less than Docker's 10 s before SIGKILL.
# Idle connections stay open longer than nginx's 60 s, so a request never meets one being closed.
CMD ["uvicorn", "app.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", \
     "--timeout-keep-alive", "75", "--timeout-lame-duck", "3", "--timeout-graceful-shutdown", "5"]
