.DEFAULT_GOAL := help

COMPOSE := docker compose
UV ?= uv

.PHONY: help init-env sync up up-all down down-v ps logs lint format test test-unit test-integration validate-compose dbt-deps dbt-parse dbt-build dbt-test dbt-docs

help: ## Show available make targets
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

init-env: ## Copy .env.example to .env if .env does not already exist
	@if [ ! -f .env ]; then \
		cp .env.example .env && echo "Created .env from .env.example"; \
	else \
		echo ".env already exists; skipping."; \
	fi

sync: ## Sync Python environment and dependencies with uv
	$(UV) sync --all-extras

up: init-env ## Start core platform services (Postgres, MinIO, Airflow)
	$(COMPOSE) up -d

up-all: init-env ## Start all services including the Flask API profile
	$(COMPOSE) --profile api up -d

down: ## Stop and remove containers while preserving volumes
	$(COMPOSE) down

down-v: ## Stop and remove containers and volumes (resets Postgres & MinIO data)
	$(COMPOSE) --profile api down -v

ps: ## List status of running Docker Compose services
	$(COMPOSE) --profile api ps

logs: ## Follow Docker Compose service logs
	$(COMPOSE) logs -f

lint: ## Run Ruff linter and format check via uv
	$(UV) run ruff check .
	$(UV) run ruff format --check .

format: ## Auto-fix lint issues and format Python files via uv
	$(UV) run ruff check --fix .
	$(UV) run ruff format .

test: ## Run unit test suite via uv
	$(UV) run pytest -v

test-unit: ## Run offline unit tests via uv
	$(UV) run pytest tests/unit -v

test-integration: ## Run live integration tests (requires Docker Postgres/MinIO) via uv
	$(UV) run pytest tests/integration -v -m integration

validate-compose: ## Validate Docker Compose YAML and env interpolation
	$(COMPOSE) --env-file .env.example config --quiet
	$(COMPOSE) --env-file .env.example --profile api config --quiet
	@echo "Docker Compose configuration is valid."

dbt-deps: ## Install dbt packages declared in warehouse/dbt/packages.yml
	$(UV) run dbt deps --project-dir warehouse/dbt --profiles-dir warehouse/dbt

dbt-parse: ## Parse and validate dbt project YAML, SQL, and DAG references
	$(UV) run dbt parse --project-dir warehouse/dbt --profiles-dir warehouse/dbt

dbt-build: ## Run dbt seeds, snapshots, models, and tests against PostgreSQL
	$(UV) run dbt build --project-dir warehouse/dbt --profiles-dir warehouse/dbt

dbt-test: ## Run dbt generic and singular data quality tests
	$(UV) run dbt test --project-dir warehouse/dbt --profiles-dir warehouse/dbt

dbt-docs: ## Generate dbt catalog and lineage documentation
	$(UV) run dbt docs generate --project-dir warehouse/dbt --profiles-dir warehouse/dbt
