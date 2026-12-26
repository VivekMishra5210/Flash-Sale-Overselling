# Run from WSL at the repo root. More targets arrive with later phases.
COMPOSE := docker compose --profile core

PROMETHEUS := prom/prometheus:v3.17.0

# Runs of the concurrency suite in `make test-concurrency`.
REPEAT ?= 20

.PHONY: help up scale observe down logs migrate seed burst bench bench-all report proof chaos test test-concurrency lint fmt typecheck test-alerts scan-secrets

help:  ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-17s %s\n", $$1, $$2}'

up:  ## Build and start postgres, redis, api and workers; wait until healthy
	$(COMPOSE) up -d --build --wait

# Every API container may open 21 Postgres connections: three and the workers together 71 of 97.
scale:  ## Like `up`, with three API containers behind nginx on port 8080
	MOCK_WEBHOOK_URL=http://nginx:8080/v1/webhooks/payments/mock \
		$(COMPOSE) --profile scale up -d --build --wait

observe:  ## Like `up`, with the dashboard on http://localhost:3000 and Prometheus on port 9090
	$(COMPOSE) --profile observability up -d --build --wait

down:  ## Stop the stack (data volume kept)
	$(COMPOSE) --profile scale --profile observability down

logs:  ## Follow logs of all services
	$(COMPOSE) logs -f --tail=200

migrate:  ## Apply Alembic migrations to the database in DATABASE_URL
	uv run alembic upgrade head

seed:  ## Create the demo tenant, product and LIVE sale (needs `make migrate`; safe to re-run)
	uv run python -m scripts.seed

# With STRATEGY, the api and workers are first rebuilt and restarted with it, and keep running it.
burst:  ## 2,000 simultaneous reserves on the demo sale; STRATEGY=atomic picks one (needs `make up migrate seed`)
	$(if $(STRATEGY),INVENTORY_STRATEGY=$(STRATEGY) $(COMPOSE) up -d --build --wait)
	uv run python -m benchmark.burst $(if $(STRATEGY),--expect-strategy $(STRATEGY)) $(ARGS)

# Both use a stack of their own (project flashguard-chaos), not the dev stack.
bench:  ## One quick round of S1, not for the report; ARGS="--only S4 --strategies atomic"
	uv run python -m benchmark.run_all --try --rounds 1 $(or $(ARGS),--only S1)

bench-all:  ## All scenarios, three rounds, about two hours; leave the computer alone. ARGS="--resume FILE"
	uv run python -m benchmark.run_all $(ARGS)

report:  ## Write docs/benchmarks.md and the README table from the newest complete result
	uv run python -m benchmark.report

# Needs `make up migrate`. The last step must fail, or the check itself is worthless.
proof:  ## Four correct strategies sell exactly 20 units to 300 buyers; naive must be caught
	uv run python -m benchmark.proof

# A stack of its own (project flashguard-chaos, ports from 15432 up); the dev stack is not touched.
chaos:  ## Break things during sales and check that all recovers; ARGS="C1 C1b --strategy redis_lua --repeat 3"
	uv run python -m benchmark.chaos $(ARGS)

test:  ## Run the test suite (needs `make up`: real Postgres + Redis)
	uv run pytest

test-concurrency:  ## Run the concurrency suite REPEAT times (default 20), stop at the first failure
	@for i in $$(seq $(REPEAT)); do \
		echo "run $$i of $(REPEAT)"; uv run pytest -q tests/concurrency || exit 1; \
	done

lint:  ## Lint and check formatting
	uv run ruff check .
	uv run ruff format --check .

fmt:  ## Auto-format and apply safe lint fixes
	uv run ruff format .
	uv run ruff check --fix .

test-alerts:  ## Check the Prometheus configuration and test the alert rules (needs Docker)
	docker run --rm -v ./infra/prometheus:/rules:ro --entrypoint promtool $(PROMETHEUS) \
		check config /rules/prometheus.yml
	docker run --rm -v ./infra/prometheus:/rules:ro --entrypoint promtool $(PROMETHEUS) \
		test rules /rules/alerts_test.yml

typecheck:  ## mypy (strict on app/)
	uv run mypy

scan-secrets:  ## Search the whole git history, PR texts and CI logs for secrets (needs Docker and gh)
	uv run python -m scripts.scan_secrets
