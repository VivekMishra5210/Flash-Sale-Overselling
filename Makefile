# Run from WSL at the repo root. More targets arrive with later phases.
COMPOSE := docker compose --profile core

.PHONY: help up down logs migrate seed burst test lint fmt typecheck

help:  ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

up:  ## Build and start postgres, redis, api; wait until all are healthy
	$(COMPOSE) up -d --build --wait

down:  ## Stop the stack (data volume kept)
	$(COMPOSE) down

logs:  ## Follow logs of all services
	$(COMPOSE) logs -f --tail=200

migrate:  ## Apply Alembic migrations to the database in DATABASE_URL
	uv run alembic upgrade head

seed:  ## Create the demo tenant, product and LIVE sale (needs `make migrate`; safe to re-run)
	uv run python -m scripts.seed

burst:  ## 2,000 simultaneous reserves against the demo sale (needs `make up migrate seed`)
	uv run python -m benchmark.burst $(ARGS)

test:  ## Run the test suite (needs `make up`: real Postgres + Redis)
	uv run pytest

lint:  ## Lint and check formatting
	uv run ruff check .
	uv run ruff format --check .

fmt:  ## Auto-format and apply safe lint fixes
	uv run ruff format .
	uv run ruff check --fix .

typecheck:  ## mypy (strict on app/)
	uv run mypy
