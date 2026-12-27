# Milestone 01 — Platform Foundation, Local Infrastructure & Core Package

| Attribute | Value |
|---|---|
| **Milestone** | `01` — Platform Foundation (Phase 1) |
| **Status** | **Completed** |
| **Merged PRs** | [#1 (`2349fba`)](https://github.com/Le-AnV/weather-platform/pull/1) — Foundation stack & core package; [#2 (`34a2c0d`)](https://github.com/Le-AnV/weather-platform/pull/2) — English PR template |
| **Primary Stack** | Python 3.12, `uv`, Docker Compose v2, PostgreSQL 16, MinIO (S3-compatible), Apache Airflow 2.10.5 (`LocalExecutor`), Pydantic v2, Polars, Ruff, Pytest, `moto[s3]` |
| **Target Data Scope** | 25 locations (20 Vietnamese cities + 5 ASEAN capitals) × 2 years of historical weather & air quality data (~900K–1M+ rows) |

---

## 1. Purpose & Objectives

### Purpose

Upgrade `weather-platform` from a single-city, serverless course prototype (v1: three AWS Lambda functions + a Flask app) into a production-styled, cloud-portable **Modern Open-Source Data Stack** foundation focused on **Data Engineering (primary)** and **Analytics Engineering (secondary)**.

Milestone 01 establishes a **zero-cost, reproducible local platform** so that all subsequent ingestion, Data Contract validation, Medallion Lakehouse processing, `dbt` modeling, and BI serving can be built and verified deterministically before any live API extraction begins.

### Concrete Objectives

1. **Standardize project layout and dependency management** using an enterprise directory structure and deterministic `uv` lockfiles (`Python 3.12`).
2. **Stand up a local Hybrid Medallion Lakehouse + Analytical Data Warehouse stack** via Docker Compose (PostgreSQL 16 + MinIO S3 + Apache Airflow 2.10.5 + optional legacy API profile).
3. **Define the canonical geographic catalog** of 25 Vietnam and ASEAN locations with validated IANA timezones (`UTC+7` and `UTC+8`).
4. **Build and offline-test the core Python package (`weather_platform`)** covering configuration, locations, S3/MinIO storage, PostgreSQL connectivity/audit logging, structured JSON logging, and weather normalization utilities.
5. **Establish database DDL and Medallion storage contracts** (`meta`, `raw`, `staging`, `intermediate`, `marts`; `bronze`, `silver`, `quarantine`).
6. **Codify engineering governance** — architecture documentation, Git branching/commit conventions, Data Contracts guide, and an English PR template.

---

## 2. Problems Solved (v1 → v2 Gap Analysis)

| Problem in Legacy v1 | Impact | Solution Implemented in Milestone 01 |
|---|---|---|
| Missing transformation modules (`parse_json` / `clean_data` referenced by legacy Lambda code did not exist in the repo) | ETL logic could not be tested or reused locally | Implemented pure-Python normalization utilities in [normalizers.py](../../src/weather_platform/etl/normalizers.py) with comprehensive unit tests in [test_normalizers.py](../../tests/unit/test_normalizers.py) |
| Broken Dockerfiles and flat ad-hoc directory layout (`app/`, `src/api/`, `infra/lambda/`) | Containers failed to build cleanly; unclear separation between infra, orchestration, warehouse, and serving | Reorganized into enterprise layout (`src/weather_platform/`, `src/weather_api/`, `infra/docker/`, `infra/postgres/init/`, `orchestration/airflow/`, `warehouse/dbt/`, `contracts/`, `config/`); preserved v1 reference intact under `infra/legacy-aws-lambda/` |
| Single city (`Asia/Ho_Chi_Minh`) and single vendor (Visual Crossing) hardcoded in scripts | No multi-region, multi-timezone, or multi-source coverage | Created [config/locations.yaml](../../config/locations.yaml) (20 VN cities across 8 regions + 5 ASEAN capitals spanning `UTC+7`/`UTC+8` and Southern Hemisphere Jakarta) validated by Pydantic v2 in [locations.py](../../src/weather_platform/locations.py) |
| Direct AWS S3/Lambda coupling with no local emulation | Required cloud credentials and incurred friction for local dev/testing | Added S3-compatible MinIO (`bronze`, `silver`, `quarantine`) and `ObjectStorageClient` ([storage.py](../../src/weather_platform/storage.py)) portable to AWS S3 solely by unsetting `S3_ENDPOINT_URL` |
| Foreign key typo (`loacation_id`) in legacy Star Schema SQL | Broken referential consistency and confusing analytical schema | Fixed to `location_id` across all Star Schema DDL in [03_create_marts_star_schema.sql](../../infra/postgres/init/03_create_marts_star_schema.sql) |
| No warehouse landing layer or pipeline audit metadata | No idempotent staging boundary, no run metrics or failure tracking | Added `meta.pipeline_runs` and five natural-key `raw.*` tables in [02_create_raw_and_meta_tables.sql](../../infra/postgres/init/02_create_raw_and_meta_tables.sql) plus `PipelineRunRecord` / `log_pipeline_run()` in [db.py](../../src/weather_platform/db.py) |
| Unpinned `.venv`/`pip` workflow and zero automated tests | Non-reproducible builds and high regression risk | Adopted `uv` ([pyproject.toml](../../pyproject.toml), `uv.lock`, `.python-version`), Ruff linting/formatting, `Makefile`, and 122 offline unit tests using `pytest` + `moto[s3]` |
| No Git, PR, or Data Contract standards | Vague branch names (e.g., `phase-1`), inconsistent PRs, risk of silent schema drift | Published [git-branching.md](../conventions/git-branching.md), [contracts/README.md](../../contracts/README.md), and [.github/pull_request_template.md](../../.github/pull_request_template.md) |

---

## 3. What Was Delivered

### 3.1 Enterprise Repository Structure & `uv` Tooling

- **[pyproject.toml](../../pyproject.toml)** & **`uv.lock`** (53 resolved packages): PEP 621 + PEP 735 `[dependency-groups] dev` (`pytest`, `pytest-cov`, `ruff`, `moto[s3]`), optional `[project.optional-dependencies] api` (`flask`, `gunicorn`), Hatchling `src/` wheel layout, Ruff (`E`, `F`, `I`, `UP`, `B`, `line-length = 100`, `target-version = "py312"`).
- **`.python-version`**: Pinned to `3.12`.
- **[Makefile](../../Makefile)**: Standardized commands — `make init-env`, `make sync`, `make up`, `make up-all`, `make down`, `make down-v`, `make ps`, `make logs`, `make lint`, `make format`, `make test`, `make validate-compose`.
- **[.env.example](../../.env.example)**: Complete environment variable template for PostgreSQL, MinIO/S3, Airflow, external APIs, and Flask API.
- Legacy root folders (`app/`, `dags/`, `dbt/`, `docker/`, `assets/`, `src/api/`, `infra/lambda/`) cleanly removed or migrated.

### 3.2 Canonical 25-Location Catalog

- **[config/locations.yaml](../../config/locations.yaml)**: 25 entries, each with 11 validated fields (`slug`, `name`, `country`, `country_code`, `region`, `climate_zone`, `latitude`, `longitude`, `timezone`, `tz_offset`, `is_capital`).
  - **20 Vietnamese cities** (`UTC+7`, `Asia/Ho_Chi_Minh`) covering all 8 geographic/climatic regions (Red River Delta, Northeast, Northwest highlands, North Central, South Central Coast, Central Highlands, Southeast, Mekong Delta & islands).
  - **5 ASEAN capitals**: Bangkok (`TH`, `UTC+7`), Jakarta (`ID`, `UTC+7`, Southern Hemisphere `-6.2088`), Singapore (`SG`, `UTC+8`), Kuala Lumpur (`MY`, `UTC+8`), Manila (`PH`, `UTC+8`).

### 3.3 Core Python Package (`src/weather_platform/`)

| Module | Key Public Components | Responsibility |
|---|---|---|
| [config.py](../../src/weather_platform/config.py) | `PostgresSettings`, `StorageSettings`, `ExternalAPISettings`, `Settings`, `get_settings()` | Pydantic v2 `BaseSettings` with `POSTGRES_*` / `S3_*` prefixes and legacy `DB_*` aliases; prevents collisions with shell `$USER`/`$HOST`/`$PORT` |
| [locations.py](../../src/weather_platform/locations.py) | `Location`, `LocationCatalog`, `load_locations()`, `resolve_locations_path()` | Immutable Pydantic catalog validation (kebab-case unique slugs, ISO-2 country codes, `zoneinfo.ZoneInfo` timezone checks) and country/region lookup helpers |
| [storage.py](../../src/weather_platform/storage.py) | `ObjectStorageClient`, `build_bronze_key()`, `build_silver_key()`, `build_quarantine_key()` | S3-compatible MinIO/AWS client (`boto3`), bucket provisioning, gzip JSON read/write, and standardized Hive-partitioned Medallion key builders |
| [db.py](../../src/weather_platform/db.py) | `PipelineRunRecord`, `create_db_engine()`, `get_psycopg2_connection()`, `check_db_connection()`, `log_pipeline_run()` | SQLAlchemy & `psycopg2` factories, health probe (`SELECT 1`), and idempotent upsert logging into `meta.pipeline_runs` |
| [logging.py](../../src/weather_platform/logging.py) | `JsonLogFormatter`, `get_logger()`, `STRUCTURED_EXTRA_FIELDS` | Single-line UTC JSON logging carrying structured context (`run_id`, `source`, `location_slug`, `duration_ms`) without duplicate handlers |
| [etl/normalizers.py](../../src/weather_platform/etl/normalizers.py) | `safe_float()`, `safe_str()`, `normalize_conditions()`, `normalize_time_only()`, `extract_hour()`, `get_part_of_day()`, `make_date_id()`, `parse_visual_crossing_payload()` | Pure-Python parsing and cleaning primitives decoupled from Pandas/Lambda runtime |

### 3.4 Local Docker Compose Infrastructure Stack

Defined in [docker-compose.yml](../../docker-compose.yml) with custom `uv`-powered Dockerfiles:

| Service | Image / Build | Port(s) | Role & Healthcheck |
|---|---|---|---|
| `postgres` | `postgres:16-alpine` | `5432` | Hosts both `weather_dwh` and `airflow` DBs; mounts `./infra/postgres/init` read-only; `pg_isready` healthcheck |
| `minio` | `dappros/minio:RELEASE.2025-09-07T16-13-09Z` | `9000` (API), `9001` (Console) | S3-compatible Lakehouse storage; `/minio/health/live` healthcheck |
| `minio-init` | `dappros/minio:RELEASE.2025-09-07T16-13-09Z` | — (one-shot) | Idempotently creates `bronze`, `silver`, and `quarantine` buckets via `mc mb --ignore-existing` |
| `airflow-init` | [infra/docker/airflow/Dockerfile](../../infra/docker/airflow/Dockerfile) (`apache/airflow:2.10.5-python3.12`) | — (one-shot) | Runs `airflow db migrate` and creates initial Admin user |
| `airflow-webserver` | `weather-platform-airflow:2.10.5` | `8080` | Airflow UI with `/health` healthcheck (`LocalExecutor`) |
| `airflow-scheduler` | `weather-platform-airflow:2.10.5` | — | DAG scheduler with `airflow jobs check` healthcheck |
| `api` *(profile `api`)* | [infra/docker/api/Dockerfile](../../infra/docker/api/Dockerfile) (`python:3.12-slim-bookworm`) | `5000` | Optional non-root (`appuser`) Gunicorn container for legacy Flask dashboard (`src.weather_api.app:app`) |

### 3.5 Airflow Platform Healthcheck DAG

- **[orchestration/airflow/dags/platform_healthcheck_dag.py](../../orchestration/airflow/dags/platform_healthcheck_dag.py)** (`dag_id="platform_healthcheck"`, `schedule=None`, TaskFlow API):
  - `check_locations_config`: verifies 25 total locations (20 VN + 5 ASEAN).
  - `check_postgres`: verifies DB connectivity and existence of all 5 warehouse schemas (`raw`, `staging`, `intermediate`, `marts`, `meta`).
  - `check_minio`: ensures and verifies `bronze`, `silver`, and `quarantine` buckets on MinIO.
  - Dependency chain: `check_locations_config() >> check_postgres() >> check_minio()`.

### 3.6 Governance & Architecture Documentation

- **[docs/project-overview.md](../project-overview.md)** (Vietnamese): Full architecture overview, 3D data scope, Lake vs. Warehouse vs. Lakehouse comparison, 4 ADRs, End-to-End pipeline, and 5-phase roadmap.
- **[docs/conventions/git-branching.md](../conventions/git-branching.md)** (Vietnamese): Explicit `<type>/<scope>-<short-kebab-description>` branch rules banning `phase-*`/`sprint-*`, Atomic Conventional Commits, and GitHub Flow.
- **[contracts/README.md](../../contracts/README.md)** (Vietnamese): Medallion Data Contracts specification (`bronze/`, `silver/`, `gold/`), quarantine policy, semantic versioning rules, and Silver `weather_hourly` YAML reference template.
- **[.github/pull_request_template.md](../../.github/pull_request_template.md)** (English): Standardized PR checklist covering Context/Why, Key Changes/What, How Tested, Data Contract/Schema/Breaking Changes Impact, and Pre-Merge verification.

---

## 4. Architecture & Data Design

### 4.1 Hybrid Medallion Lakehouse + Analytical Data Warehouse

```mermaid
flowchart LR
    subgraph Storage["MinIO S3-Compatible Lakehouse (:9000 / :9001)"]
        BR["bronze/\nsource=.../location=.../dt=YYYY-MM-DD/raw.json.gz"]
        SV["silver/\ndataset/year=YYYY/month=MM/location=.../data.parquet"]
        QR["quarantine/\nsource=.../location=.../dt=YYYY-MM-DD/run_id=....json.gz"]
    end

    subgraph Warehouse["PostgreSQL 16 (:5432 / weather_dwh)"]
        META["meta.pipeline_runs\n(Audit & Metrics)"]
        RAW["raw.*\n(5 Idempotent Landing Tables)"]
        STG["staging.*\n(dbt - Milestone 03)"]
        INT["intermediate.*\n(dbt - Milestone 03)"]
        MARTS["marts.*\n(Kimball Star Schema)"]
        RAW --> STG --> INT --> MARTS
    end

    subgraph Orchestration["Apache Airflow 2.10.5 (:8080)"]
        AF["LocalExecutor + weather_platform\n(platform_healthcheck DAG)"]
    end

    AF -.-> Storage
    AF -.-> Warehouse
    BR -->|"Contract Gate (Milestone 02)"| SV
    BR -->|"Violations (Milestone 02)"| QR
    SV -->|"Idempotent Upsert (Milestone 02)"| RAW
```

### 4.2 Database Design (PostgreSQL 16)

Three idempotent initialization scripts under `infra/postgres/init/` provision **2 databases**, **5 schemas**, and **11 tables**:

1. **[01_init_databases_and_schemas.sql](../../infra/postgres/init/01_init_databases_and_schemas.sql)** — Creates the dedicated `airflow` metadata database via `\gexec`, creates `raw`, `staging`, `intermediate`, `marts`, and `meta` inside `weather_dwh`, and sets `search_path TO public, marts`.
2. **[02_create_raw_and_meta_tables.sql](../../infra/postgres/init/02_create_raw_and_meta_tables.sql)** — Creates `meta.pipeline_runs` and five natural-key `raw.*` tables designed for multi-source idempotent upserts (`ON CONFLICT ... DO UPDATE`). Foreign keys are intentionally omitted in `raw` so ingestion never blocks on landing; validation is enforced upstream at the Silver Data Contract gate.
3. **[03_create_marts_star_schema.sql](../../infra/postgres/init/03_create_marts_star_schema.sql)** — Creates the Kimball Star Schema (`marts.dim_location`, `marts.dim_date`, `marts.dim_time`, `marts.fact_weather_daily`, `marts.fact_weather_hourly`) with enforced foreign keys and uniqueness constraints (`uq_fact_weather_daily_loc_date`, `uq_fact_weather_hourly_loc_date_time`).

#### ERD — Observability (`meta`) & Landing Zone (`raw`)

```mermaid
erDiagram
    META_PIPELINE_RUNS {
        text run_id PK
        text pipeline_name
        text source
        text location_slug
        date target_date
        text status
        int rows_extracted
        int rows_loaded
        int rows_quarantined
        int duration_ms
        text error_message
        timestamptz started_at
        timestamptz finished_at
    }

    RAW_LOCATIONS {
        text location_slug PK
        text name
        text country
        text country_code
        text region
        text climate_zone
        double latitude
        double longitude
        text timezone
        double tz_offset
        boolean is_capital
        timestamptz updated_at
    }

    RAW_WEATHER_DAILY {
        text source PK
        text location_slug PK
        date obs_date PK
        smallint weather_code
        double tempmax
        double tempmin
        double temp
        double humidity
        double precip
        double rain
        double windspeed
        double pressure
        double uvindex
        time sunrise
        time sunset
        timestamptz ingested_at
    }

    RAW_WEATHER_HOURLY {
        text source PK
        text location_slug PK
        timestamptz obs_timestamp_utc PK
        date obs_date
        smallint obs_hour
        smallint weather_code
        double temp
        double feelslike
        double humidity
        double precip
        double rain
        double windspeed
        double pressure
        double surface_pressure
        double cloudcover
        double uvindex
        timestamptz ingested_at
    }

    RAW_AIR_QUALITY_HOURLY {
        text source PK
        text location_slug PK
        timestamptz obs_timestamp_utc PK
        date obs_date
        double pm2_5
        double pm10
        double carbon_monoxide
        double nitrogen_dioxide
        double sulphur_dioxide
        double ozone
        double uv_index
        double us_aqi
        double european_aqi
        timestamptz ingested_at
    }

    RAW_WEATHER_FORECAST_HOURLY {
        text source PK
        text location_slug PK
        date forecast_issued_date PK
        timestamptz target_timestamp_utc PK
        smallint lead_hours
        double temp
        double feelslike
        double humidity
        double precip
        double precipprob
        double windspeed
        double winddir
        double cloudcover
        double pressure
        text conditions
        timestamptz ingested_at
    }

    RAW_LOCATIONS ||..o{ META_PIPELINE_RUNS : "logical ref"
    RAW_LOCATIONS ||..o{ RAW_WEATHER_DAILY : "logical ref"
    RAW_LOCATIONS ||..o{ RAW_WEATHER_HOURLY : "logical ref"
    RAW_LOCATIONS ||..o{ RAW_AIR_QUALITY_HOURLY : "logical ref"
    RAW_LOCATIONS ||..o{ RAW_WEATHER_FORECAST_HOURLY : "logical ref"
```

#### ERD — Analytical Star Schema (`marts`)

```mermaid
erDiagram
    DIM_LOCATION {
        serial location_id PK
        text location_slug UK
        text address UK
        text resolved_city
        text resolved_country
        text region
        text climate_zone
        double latitude
        double longitude
        text timezone
        double tzoffset
        boolean is_capital
        timestamptz updated_at
    }

    DIM_DATE {
        int date_id PK
        date full_date
        smallint year
        smallint month
        smallint day
        text day_name
        boolean is_weekend
    }

    DIM_TIME {
        smallint time_id PK
        time time_string
        text part_of_date
    }

    FACT_WEATHER_DAILY {
        bigserial daily_fact_id PK
        int location_id FK
        int date_id FK
        text conditions
        double tempmax
        double tempmin
        double temp
        double humidity
        double precip
        double windspeed
        double uvindex
        double avg_pm2_5
        double max_us_aqi
        double heat_index_max
        timestamptz updated_at
    }

    FACT_WEATHER_HOURLY {
        bigserial hourly_fact_id PK
        int location_id FK
        int date_id FK
        smallint time_id FK
        text conditions
        double temp
        double feelslike
        double humidity
        double precip
        double windspeed
        double pressure
        double uvindex
        double pm2_5
        double pm10
        double us_aqi
        double european_aqi
        timestamptz updated_at
    }

    DIM_LOCATION ||--o{ FACT_WEATHER_DAILY : "has daily facts"
    DIM_DATE ||--o{ FACT_WEATHER_DAILY : "indexed by date"
    DIM_LOCATION ||--o{ FACT_WEATHER_HOURLY : "has hourly facts"
    DIM_DATE ||--o{ FACT_WEATHER_HOURLY : "indexed by date"
    DIM_TIME ||--o{ FACT_WEATHER_HOURLY : "indexed by hour"
```

---

## 5. Verification & Evidence

All checks were executed locally via `uv` and Docker Compose prior to merging PR #1:

| Verification Check | Command | Observed Result |
|---|---|---|
| Dependency lock integrity | `uv lock --check` | `Resolved 53 packages` (exit `0`) |
| Linting & formatting | `make lint` (`ruff check .` & `ruff format --check .`) | `All checks passed!`, all formatted files clean (exit `0`) |
| Offline unit test suite | `make test` (`uv run pytest -v`) | **`122 passed, 0 skipped`** in `~0.55s` (covers config, real 25-location YAML catalog, `moto[s3]` storage, DB/logging, and normalizers) |
| Docker Compose validation | `make validate-compose` | Exit `0` for both default stack and `--profile api` |
| Airflow DAG syntax | `uv run python -m py_compile orchestration/airflow/dags/platform_healthcheck_dag.py` | Exit `0` |
| Live Docker smoke test (`postgres` + `minio` + `minio-init`) | `docker compose up -d postgres minio minio-init` + verification probes + `docker compose down -v` | `postgres=healthy`, `minio=healthy`, `minio-init=exited(0)`; verified 2 DBs (`airflow`, `weather_dwh`), 5 schemas, 11 tables, idempotent SQL re-run, 3 buckets (`bronze`, `silver`, `quarantine`), gzip JSON round-trip, and `meta.pipeline_runs` upsert |
| Documentation link audit | Markdown relative-link check across `README.md`, `docs/`, `contracts/` | `0` broken links |

---

## 6. Key Engineering Decisions & Operational Fixes

1. **MinIO image selection**: Official `minio/minio` and `minio/mc` Docker Hub repositories are archived/unpullable without authentication; switched both `minio` and `minio-init` in [docker-compose.yml](../../docker-compose.yml) to the publicly pullable `dappros/minio:RELEASE.2025-09-07T16-13-09Z` image bundling `minio`, `mc`, `curl`, and `sh`.
2. **Airflow SQLAlchemy compatibility**: Apache Airflow `2.10.5` pins `SQLAlchemy <2.0` inside `/home/airflow/.local`. [infra/docker/airflow/Dockerfile](../../infra/docker/airflow/Dockerfile) installs core runtime libraries explicitly and installs `weather_platform` with `--no-deps` so Airflow's ORM constraints are never broken.
3. **Shell environment collision protection**: `PostgresSettings` in [config.py](../../src/weather_platform/config.py) enforces `env_prefix="POSTGRES_"` with explicit `DB_*` validation aliases so host shell variables like `$USER`, `$HOST`, or `$PORT` never hijack local database connections.
4. **Legacy code isolation**: `infra/legacy-aws-lambda` is excluded from Ruff, and `src/weather_api/app.py` is excluded from `ruff format` (with `E501` ignored) so legacy reference code stays untouched until modernized in Milestone 04.

---

## 7. Known Limitations & Handoff to Milestone 02

- **No live data ingested yet**: MinIO buckets (`bronze`, `silver`, `quarantine`) and PostgreSQL `raw.*` / `marts.*` tables are intentionally empty at the end of Milestone 01.
- **`staging` and `intermediate` schemas empty**: Populated by `dbt-core` in Milestone 03.
- **Minor schema refinements to review during Milestone 02–03**:
  - Consider adding `weather_code` and `rain` to `raw.weather_forecast_hourly` if WMO code / rainfall forecast accuracy is tracked.
  - Consider adding `obs_hour` to `raw.air_quality_hourly` for 1-to-1 structural symmetry with `raw.weather_hourly`.
  - Decide in Milestone 03 whether `dbt-core` assumes full DDL ownership of `marts.*` (superseding `03_create_marts_star_schema.sql`).
- **Legacy `README.md` body and `docs/assets/schema.png`**: Retained from v1 and scheduled for a full refresh once live backfill metrics, `dbt` lineage, and BI dashboards are ready.
- **Next Milestone (`02-ingestion-lakehouse-backfill.md`) entry branches**:
  1. `feat/open-meteo-bronze-ingestion`
  2. `feat/silver-parquet-pandera-contracts`
  3. `feat/raw-postgres-idempotent-loader`
  4. `feat/two-year-historical-backfill`
