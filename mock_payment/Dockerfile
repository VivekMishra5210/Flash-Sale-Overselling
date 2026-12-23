# syntax=docker/dockerfile:1
# Same base and dependencies as the main Dockerfile, but none of the app's code: the mock must not be
# able to share a bug with the code it tests. Build context: the repo root.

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
COPY mock_payment ./mock_payment

USER app
EXPOSE 8001

# --workers 1: orders are kept in this process's memory.
CMD ["uvicorn", "mock_payment.main:create_mock_app", "--factory", "--host", "0.0.0.0", "--port", "8001", "--workers", "1"]
