# Tenant Provisioning Control Plane -- single command runner.
#
# The two commands a reviewer needs:
#     make up      builds and boots everything (Postgres, RabbitMQ, API, worker)
#     make test    runs the full test suite in containers
#
# `make help` lists the rest.

SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE ?= docker compose
RUN     := $(COMPOSE) run --no-TTY --rm --build
API_URL ?= http://localhost:8080

# Local (non-container) development uses a venv; see `make venv`.
VENV    := .venv
PY      := $(VENV)/bin/python
PIP     := $(VENV)/bin/pip

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
	  | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[1m%-18s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------- boot / teardown

.PHONY: up
up: ## Build and boot the whole stack, then wait until the API is ready
	$(COMPOSE) up --build -d
	@echo "waiting for the control plane to become ready..."
	@for i in $$(seq 1 60); do \
	  if curl -fsS $(API_URL)/healthz >/dev/null 2>&1; then \
	    echo ""; \
	    echo "control plane ready   -> $(API_URL)"; \
	    echo "openapi / swagger ui  -> $(API_URL)/docs"; \
	    echo "rabbitmq management   -> http://localhost:15672 (guest/guest)"; \
	    echo ""; \
	    echo "next: make demo"; \
	    exit 0; \
	  fi; \
	  sleep 2; \
	done; \
	echo "API did not become ready in time; showing logs:"; \
	$(COMPOSE) logs --tail=80 control-plane; \
	exit 1

.PHONY: down
down: ## Stop the stack and discard its volumes
	$(COMPOSE) down --volumes --remove-orphans

.PHONY: restart-api
restart-api: ## Restart only the control plane (proves tenants survive a restart)
	$(COMPOSE) restart control-plane

.PHONY: logs
logs: ## Tail logs from every service
	$(COMPOSE) logs -f

.PHONY: ps
ps: ## Show container status
	$(COMPOSE) ps

# ---------------------------------------------------------------- tests

.PHONY: test
test: ## Run the FULL suite (unit + integration + e2e) in containers
	$(RUN) tests

.PHONY: test-unit
test-unit: ## Run only the fast, pure unit tests in containers
	$(RUN) tests pytest -m unit

# ---------------------------------------------------------------- quality gates

.PHONY: verify
verify: ## Every quality gate: format check, lint, types, security, full suite
	$(RUN) tests ./scripts/quality_gates.sh

.PHONY: fmt
fmt: ## Format all code in place (ruff format + import/lint autofix)
	$(RUN) tests sh -c 'ruff format . && ruff check --fix .'

# ---------------------------------------------------------------- demos

.PHONY: demo
demo: ## Walk a tenant through its full lifecycle against the running API
	API_URL=$(API_URL) ./scripts/lifecycle_demo.sh

.PHONY: demo-failure
demo-failure: ## Restart the worker with --fail-rate=1 and watch a tenant fail, then destroy it
	API_URL=$(API_URL) ./scripts/failure_demo.sh

.PHONY: demo-redelivery
demo-redelivery: ## Publish duplicate and out-of-order updates straight onto the broker
	API_URL=$(API_URL) ./scripts/redelivery_demo.sh

.PHONY: load-test
load-test: ## Hammer the concurrency rules: racing creates and racing PATCHes
	API_URL=$(API_URL) python3 ./scripts/load_test.py

# ---------------------------------------------------------------- local (no container) development
#
# Everything above runs in containers, which is what the setup guide uses.
# The targets below are for working on the code with a local venv; they expect
# Postgres and RabbitMQ to be reachable (`make deps-up` starts just those two).

.PHONY: venv
venv: ## Create the local venv and install the project with dev extras
	python3 -m venv $(VENV)
	$(PIP) install --quiet --upgrade pip
	$(PIP) install --quiet --editable '.[dev]'

.PHONY: deps-up
deps-up: ## Start only Postgres and RabbitMQ (for local, non-container development)
	$(COMPOSE) up -d postgres rabbitmq

.PHONY: dev-api
dev-api: ## Run the control plane from the local venv with autoreload
	$(PY) -m uvicorn controlplane.main:app --factory --reload --host 0.0.0.0 --port 8080

.PHONY: dev-worker
dev-worker: ## Run the worker simulator from the local venv ($WORKER_ARGS is passed through)
	$(PY) -m worker $(WORKER_ARGS)

.PHONY: dev-test
dev-test: ## Run the full suite from the local venv
	$(PY) -m pytest

.PHONY: dev-verify
dev-verify: ## Run every quality gate from the local venv
	./scripts/quality_gates.sh
