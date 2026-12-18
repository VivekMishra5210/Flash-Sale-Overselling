# Phase 0 — Foundation (plan)

Status: **built 2026-12-17; local checks pass; waiting for CI green after push.** Source: `docs/plan.md` §11 Phase 0. Rules: `CLAUDE.md`.

Goal: an empty but production-shaped skeleton. `make up` starts Postgres, Redis and the API; `/readyz`
returns 200 when both are reachable; CI is green. No domain tables, strategies or business endpoints
(those start in Phase 1).

## Environment and git
- Repo lives in WSL at `~/projects/flashguard`; Claude Code runs from inside WSL (D10).
- graphify is kept, reinstalled for Linux.
- The owner does all git operations: creates branch `phase-0-foundation`, commits, pushes. At the end of the
  phase Claude suggests a commit message and the list of files to commit.
- GitHub remote already exists (D13).
- `.gitattributes` already has `* text=auto eol=lf` (done before Phase 0).

## Patterns to mirror
None: no application code exists yet. Everything follows `docs/plan.md` §14.

## Files to create
| File | Purpose |
|---|---|
| `pyproject.toml`, `uv.lock`, `.python-version` | uv project, Python 3.12; ruff, mypy (strict on `app/`; add `workers/` when it exists), pytest (`asyncio_mode=auto`) config |
| `app/main.py` | `create_app()` factory; lifespan opens/closes DB engine and Redis client; registers middleware, error handlers, health router |
| `app/config.py` | `Settings` (pydantic-settings): `DATABASE_URL`, `REDIS_URL`, `LOG_LEVEL`, `LOG_JSON`, `ENVIRONMENT` |
| `app/core/logging.py` | structlog JSON setup; pure-ASGI request_id middleware (accept `X-Request-ID` or generate uuid4, bind to contextvars, echo in response) |
| `app/core/errors.py` | `AppError(code, status, title)`; problem+json handlers for `AppError`, `HTTPException`, validation (`422 VALIDATION_ERROR`), unhandled (`500 INTERNAL_ERROR`, no details leaked; stack trace logged) |
| `app/db/session.py` | async engine + `async_sessionmaker(expire_on_commit=False)` |
| `app/db/redis.py` | `redis.asyncio` client |
| `app/db/models/base.py` | `DeclarativeBase` with a constraint naming convention |
| `app/api/deps.py`, `app/api/health.py` | `/healthz` (always 200); `/readyz` = `SELECT 1` + Redis `PING`, 1s timeout each; `503 DEPENDENCY_UNAVAILABLE` naming the failed dependency |
| `alembic.ini`, `migrations/env.py`, `migrations/versions/.gitkeep` | async Alembic, URL from `Settings`; no revisions yet |
| `Dockerfile`, `.dockerignore` | two-stage uv build, non-root; `uvicorn app.main:create_app --factory --workers 1` (D11) |
| `docker-compose.yml` | profile `core`: postgres:16, redis:7, api; healthchecks; api waits for healthy deps; ports published for local tests |
| `Makefile` | Phase 0 targets only: `up`, `down`, `logs`, `migrate`, `test`, `lint`, `fmt`, `typecheck` |
| `.env.example`, `.gitignore` | every variable documented |
| `.github/workflows/ci.yml` | `ruff check`, `ruff format --check`, `mypy`, `pytest` with Postgres 16 + Redis 7 service containers |
| `tests/conftest.py` | app/client fixtures via httpx `ASGITransport`, real Postgres + Redis |
| `tests/integration/test_health.py` | healthz 200; readyz 200 with real services; readyz 503 problem+json when Redis URL points at a dead port; request_id echoed |
| `tests/unit/test_errors.py` | problem+json shape and media type; 500 leaks no details |
| `CLAUDE.md` (update at end) | status, commands marked real |

Dependencies (all from the fixed stack). Runtime: fastapi, uvicorn, pydantic, pydantic-settings,
sqlalchemy[asyncio], asyncpg, alembic, redis, structlog. Dev: pytest, pytest-asyncio, httpx, ruff, mypy.
`prometheus-client` waits for Phase 9. Versions are whatever `uv add` resolves, locked in `uv.lock`.

## Decisions (no ADR needed; all reversible)
1. **Tests run on the host (WSL) against Compose's published ports**, the same shape as CI (runner + service
   containers). Rejected: `docker compose run api pytest` (rebuild per change, slower loop).
2. **Pure ASGI request_id middleware**, not `BaseHTTPMiddleware` (known contextvar propagation and streaming
   problems).
3. **Readiness check with timeouts**, so `/readyz` fails fast with 503 instead of hanging when a dependency is down.
4. **Constraint naming convention from day one**: renaming constraints after migrations exist is painful.

## Risks
| Risk | Impact | Mitigation |
|---|---|---|
| `.claude/settings.json` graphify hooks point to `C:/Users/vivek/.local/bin/graphify.EXE` | Hooks fail inside WSL | Owner updates the hook commands to the Linux graphify path after the move |
| CI's first run surfaces runner-vs-local differences (ports, service readiness) | Low | Service-container healthchecks in the workflow |
| mypy strict vs SQLAlchemy/redis typing quirks | Low | Use the libraries' own types; any `type: ignore` names the error code and says why |

## Done when
- `make up` brings the stack up healthy; `curl localhost:8000/readyz` returns 200.
- `make lint typecheck test` pass locally.
- CI is green after the owner pushes `phase-0-foundation`.
- Claude reports what was built, how to verify it, and a suggested commit message + file list.

Complexity: low to medium (about 20 small files).
