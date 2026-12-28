# Milestone 03 — Airflow Orchestration, `dbt-core` Star Schema & SCD2 Marts

| Attribute | Value |
|---|---|
| **Milestone** | `03` — Airflow Orchestration & Analytics Engineering (Phase 3) |
| **Status** | **Implemented (Pending PR on `feat/dbt-star-schema-airflow-cosmos`)** |
| **Primary Stack** | `dbt-core==1.12.8`, `dbt-postgres==1.11.0`, `dbt-labs/dbt_utils==1.4.2`, Apache Airflow `3.0.6` (`LocalExecutor`, `api-server`, `dag-processor`, `SimpleAuthManager`), `astronomer-cosmos>=1.11`, PostgreSQL 16, Python 3.12, `uv`, Ruff, Pytest |
| **Warehouse Layers** | `raw` → `staging` (views) → `snapshots` (SCD Type 2) → `intermediate` (views) → `marts` (Star Schema + 3 Analytical Data Marts) |

---

## 1. Purpose & Objectives

### Purpose

Automate daily end-to-end orchestration and transform landed PostgreSQL `raw.*` tables from [Milestone 02](./02-ingestion-lakehouse-backfill.md) into a tested, documented, contract-enforced **Kimball Star Schema** and **Analytical Data Marts** powered by **`dbt-core`**, **Airflow Dynamic Task Mapping**, **Data-Aware Scheduling (Datasets)**, and **`astronomer-cosmos`**.

### Concrete Objectives

1. **Establish `dbt-core` as the single DDL owner** of `staging`, `intermediate`, `marts`, and `snapshots` inside `weather_dwh`, eliminating hard foreign-key rebuild conflicts with `03_create_marts_star_schema.sql`.
2. **Build a layered Analytics Engineering project (`warehouse/dbt/`)**: 5 staging views, 1 SCD Type 2 snapshot (`snap_locations`), 2 intermediate models, 5 Kimball Star Schema tables (100% compatible with legacy Flask queries), and 3 analytical Data Marts.
3. **Enforce Gold Data Contracts (`contracts/gold/*.yaml`)** synchronized 1-to-1 with dbt `contract: {enforced: true}` definitions and custom generic/singular quality tests.
4. **Modernize Airflow 3 orchestration** with decoupled `airflow-apiserver`, standalone `airflow-dag-processor`, `SimpleAuthManager`, and two DAGs connected via **Airflow 3 Assets (`airflow.sdk.Asset`)**: `weather_daily_ingestion` (Dynamic Task Mapping `.expand()` over 5 city batches) and `weather_dbt_transform` (`astronomer-cosmos` `DbtTaskGroup` rendering each dbt model/snapshot/test as an individual task).
5. **Isolate `dbt` dependencies safely** inside `/opt/airflow/dbt_venv` within the Airflow 3.0.6 Docker image so `dbt-core` never conflicts with Airflow's dependencies, and route dbt `target/`/`logs/` to `/tmp` with a named `airflow_logs` volume to prevent host UID permission errors.

---

## 2. Problems Solved

| Engineering Gap / Risk | Impact if Unaddressed | Solution Implemented in Milestone 03 |
|---|---|---|
| Legacy `03_create_marts_star_schema.sql` pre-created hard PostgreSQL `FOREIGN KEY` constraints in `marts.*` | Blocked `dbt build` when rebuilding `marts.dim_location` without `DROP ... CASCADE` | Refactored [03_create_marts_star_schema.sql](../../infra/postgres/init/03_create_marts_star_schema.sql) to idempotently create `snapshots` and delegated `marts.*` DDL ownership cleanly to `warehouse/dbt/` |
| dbt's default `generate_schema_name` prefixes custom schemas as `public_marts` / `public_staging` | Broke `search_path = public, marts` and legacy Flask API SQL queries | Added [generate_schema_name.sql](../../warehouse/dbt/macros/generate_schema_name.sql) macro so schemas render verbatim as `staging`, `intermediate`, `marts`, and `snapshots` |
| Monolithic `BashOperator("dbt run")` hides model-level failures and lineage inside Airflow | Difficult partial retries and zero visual DAG lineage on Airflow UI | Integrated **`astronomer-cosmos`** `DbtTaskGroup` (`TestBehavior.AFTER_EACH`) in [weather_dbt_transform_dag.py](../../orchestration/airflow/dags/weather_dbt_transform_dag.py) |
| Risk of Python dependency conflicts between `dbt-core`/`dbt-postgres` and Airflow 3.0.6 | Broken Airflow API server, scheduler, or DAG processor builds | Installed `dbt-core` + `dbt-postgres` in an isolated `/opt/airflow/dbt_venv` inside [infra/docker/airflow/Dockerfile](../../infra/docker/airflow/Dockerfile) referenced via `DBT_EXECUTABLE_PATH` |
| Bind-mounting `./logs` and writing dbt artifacts into host-owned `./warehouse/dbt` caused `PermissionError` for container UID `50000` | `airflow-init` exited `1` on first boot | Switched to named Docker volume `airflow_logs:/opt/airflow/logs` and routed `DBT_TARGET_PATH=/tmp/dbt_target` / `DBT_LOG_PATH=/tmp/dbt_logs` in [docker-compose.yml](../../docker-compose.yml) |
| In-place overwrites of location metadata lose historical attribute changes | Unauditable historical reporting if region or climate zone changes | Implemented SCD Type 2 snapshot [snap_locations.sql](../../warehouse/dbt/snapshots/snap_locations.sql) tracking `valid_from` / `valid_to` with `marts.dim_location` exposing current rows |
| Sequential single-task ingestion across 25 cities slows daily runs and hides batch failures | Poor fault isolation and delayed downstream transformation | Added `build_location_batches()` ([orchestration.py](../../src/weather_platform/orchestration.py)) and `.expand()` Dynamic Task Mapping in [weather_daily_ingestion_dag.py](../../orchestration/airflow/dags/weather_daily_ingestion_dag.py) publishing Airflow Datasets |
| No automated parity check between Gold YAML contracts and serving tables | Silent schema drift breaking BI dashboards or REST API consumers | Added 4 active `v1.0.0` Gold contracts under `contracts/gold/` enforced by dbt model contracts and verified automatically in [test_contracts.py](../../tests/unit/test_contracts.py) |

---

## 3. What Was Delivered

### 3.1 Tooling, Docker Isolation & `Makefile`

- **[pyproject.toml](../../pyproject.toml)** & **`uv.lock`** (99 resolved packages): Added optional `[project.optional-dependencies] dbt` extra (`dbt-core>=1.9,<2.0` → `1.12.8`, `dbt-postgres>=1.9,<2.0` → `1.11.0`).
- **[infra/docker/airflow/Dockerfile](../../infra/docker/airflow/Dockerfile)**: Upgraded base image to `apache/airflow:3.0.6-python3.12`, installed `astronomer-cosmos>=1.11` into Airflow's virtualenv, and isolated `dbt-core`/`dbt-postgres` inside `/opt/airflow/dbt_venv` (`DBT_EXECUTABLE_PATH=/opt/airflow/dbt_venv/bin/dbt`).
- **[docker-compose.yml](../../docker-compose.yml)** & **[.env.example](../../.env.example)**: Migrated to Airflow 3 services (`airflow-apiserver` with `/api/v2/monitor/health`, `airflow-scheduler`, standalone `airflow-dag-processor`), `SimpleAuthManager` (`admin`/`admin`), `AIRFLOW__CORE__EXECUTION_API_SERVER_URL`, `AIRFLOW__COSMOS__USE_DATASET_AIRFLOW3_URI_STANDARD=true`, named `airflow_logs` volume, `/tmp/dbt_target` & `/tmp/dbt_logs`, `AIRFLOW_JWT_SECRET`, and optional `ALERT_WEBHOOK_URL`.
- **[infra/postgres/init/03_create_marts_star_schema.sql](../../infra/postgres/init/03_create_marts_star_schema.sql)**: Replaced legacy hard-FK `marts` DDL with idempotent `CREATE SCHEMA IF NOT EXISTS snapshots;`.
- **[Makefile](../../Makefile)**: Added `dbt-deps`, `dbt-parse`, `dbt-build`, `dbt-test`, and `dbt-docs` targets.

### 3.2 `dbt-core` Analytics Engineering Project (`warehouse/dbt/`)

| Layer | Models / Files | Materialization & Key Logic |
|---|---|---|
| **Config & Macros** | [dbt_project.yml](../../warehouse/dbt/dbt_project.yml), [profiles.yml](../../warehouse/dbt/profiles.yml), [packages.yml](../../warehouse/dbt/packages.yml), [generate_schema_name.sql](../../warehouse/dbt/macros/generate_schema_name.sql), [heat_index.sql](../../warehouse/dbt/macros/heat_index.sql) | Verbatim custom schemas, `env_var()` Postgres profile, `dbt-labs/dbt_utils` (`1.4.2`), NOAA/Rothfusz heat index macro in Celsius |
| **Staging (`staging.*`)** | `_sources.yml`, `stg_locations`, `stg_weather_daily`, `stg_weather_hourly`, `stg_air_quality_hourly`, `stg_weather_forecast_hourly`, `_stg_models.yml` | Views; source freshness (`warn_after: 26h`, `error_after: 48h`), PK deduplication keeping latest `ingested_at`, `date_id`/`time_id` derivation, local `obs_hour` timezone fallback, non-negative `lead_hours` filter |
| **Snapshots (`snapshots.*`)** | [snap_locations.sql](../../warehouse/dbt/snapshots/snap_locations.sql) | SCD Type 2 `check` strategy over 10 tracked columns with `invalidate_hard_deletes=True` |
| **Intermediate (`intermediate.*`)** | `int_weather_aqi_hourly`, `int_forecast_accuracy`, `_int_models.yml` | Views; canonical source prioritization (`open_meteo` > `visual_crossing`), Weather + AQI join, Rothfusz heat index & EPA AQI categories, hourly forecast error metrics (`temp_error`, `abs_temp_error`, `sq_temp_error`, `lead_day_bucket`) |
| **Star Schema (`marts.*`)** | `dim_location`, `dim_date`, `dim_time`, `fact_weather_daily`, `fact_weather_hourly` | `dim_location` reads current SCD2 rows (`dbt_valid_to IS NULL`); `dim_date` spans `2023–2028` + observed historical dates; `dim_time` outputs 24 Postgres `TIME` rows; both fact tables use `incremental` (`delete+insert`, `on_schema_change='append_new_columns'`) with **enforced dbt contracts** and 100% compatibility with `src/weather_api/app.py` |
| **Analytical Marts (`marts.*`)** | `mart_city_weather_aqi_daily`, `mart_forecast_accuracy`, `mart_extreme_weather_events` | Tables; 7-day rolling temp/PM2.5 window averages, monthly anomaly, heatwave/heavy-rain flags, MAE/RMSE/bias verification, and extreme event detection (`extreme_heat`, `heavy_rainfall`, `high_wind`, `hazardous_air_quality`) |
| **Custom Tests (`tests/`)** | `generic/values_in_range.sql`, `assert_fact_weather_daily_temp_order.sql`, `assert_fact_weather_daily_grain_unique.sql`, `assert_fact_weather_hourly_grain_unique.sql`, `assert_forecast_accuracy_non_negative_errors.sql` | Reusable range check + singular invariants (temperature ordering, strict fact table grain uniqueness, RMSE ≥ MAE ≥ 0) |

### 3.3 Gold Data Contracts (`contracts/gold/`)

Four active `v1.0.0` Gold YAML contracts synchronized with `warehouse/dbt/models/marts/_marts_models.yml` (`contract: {enforced: true}`):
- [fact_weather_daily.yaml](../../contracts/gold/fact_weather_daily.yaml)
- [fact_weather_hourly.yaml](../../contracts/gold/fact_weather_hourly.yaml)
- [mart_city_weather_aqi_daily.yaml](../../contracts/gold/mart_city_weather_aqi_daily.yaml)
- [mart_forecast_accuracy.yaml](../../contracts/gold/mart_forecast_accuracy.yaml)

### 3.4 Airflow Orchestration (`src/weather_platform/orchestration.py` & DAGs)

- **[src/weather_platform/orchestration.py](../../src/weather_platform/orchestration.py)**: Pure-Python helpers (unit-testable offline without Airflow installed): Dataset URI constants, `build_location_batches()` (25 cities → 5 deterministic batches), `format_failure_alert_payload()`, and `notify_task_failure()` (structured JSON logging + optional `ALERT_WEBHOOK_URL` POST).
- **[orchestration/airflow/dags/weather_daily_ingestion_dag.py](../../orchestration/airflow/dags/weather_daily_ingestion_dag.py)** (`dag_id="weather_daily_ingestion"`, `0 2 * * *`): Uses Airflow 3 Task SDK (`from airflow.sdk import Asset, dag, task`), upserts 25 locations, fans out `ingest_location_batch.partial(...).expand(...)` across 5 batches via **Dynamic Task Mapping**, and publishes `RAW_WEATHER_ASSET`, `RAW_AIR_QUALITY_ASSET`, and `RAW_FORECAST_ASSET` upon full success.
- **[orchestration/airflow/dags/weather_dbt_transform_dag.py](../../orchestration/airflow/dags/weather_dbt_transform_dag.py)** (`dag_id="weather_dbt_transform"`): Triggered via **Asset-Aware Scheduling** when all 3 raw Assets update; runs `astronomer-cosmos` `DbtTaskGroup` (`TestBehavior.AFTER_EACH`) and emits `MARTS_READY_ASSET`.
- **[orchestration/airflow/dags/platform_healthcheck_dag.py](../../orchestration/airflow/dags/platform_healthcheck_dag.py)**: Migrated imports to `from airflow.sdk import dag, task`.

---

## 4. Architecture & Lineage Design

### 4.1 Airflow Data-Aware Orchestration Flow

```mermaid
flowchart LR
    subgraph IngestionDAG["DAG: weather_daily_ingestion (0 2 * * *)"]
        P["prepare_location_batches\n(upsert 25 locations -> 5 batches)"]
        M["ingest_location_batch.expand()\n(Dynamic Task Mapping x5)"]
        PUB["publish_raw_datasets\n(verify 0 failed batches)"]
        P --> M --> PUB
    end

    subgraph Assets["Airflow 3 Assets"]
        D1["postgres://postgres:5432/weather_dwh/raw/weather_daily"]
        D2["postgres://postgres:5432/weather_dwh/raw/air_quality_hourly"]
        D3["postgres://postgres:5432/weather_dwh/raw/weather_forecast_hourly"]
        D4["postgres://postgres:5432/weather_dwh/marts/ready"]
    end

    subgraph DbtDAG["DAG: weather_dbt_transform (Cosmos)"]
        TG["DbtTaskGroup: dbt_weather_platform\n(TestBehavior.AFTER_EACH)"]
        DONE["publish_marts_ready"]
        TG --> DONE
    end

    PUB --> D1 & D2 & D3
    D1 & D2 & D3 --> TG
    DONE --> D4
```

### 4.2 `dbt` Model Lineage (`raw` → `marts`)

```mermaid
flowchart LR
    subgraph Raw["raw.* (Phase 2)"]
        RL["raw.locations"]
        RWD["raw.weather_daily"]
        RWH["raw.weather_hourly"]
        RAQ["raw.air_quality_hourly"]
        RF["raw.weather_forecast_hourly"]
    end

    subgraph Staging["staging.* (views)"]
        SL["stg_locations"]
        SWD["stg_weather_daily"]
        SWH["stg_weather_hourly"]
        SAQ["stg_air_quality_hourly"]
        SF["stg_weather_forecast_hourly"]
    end

    subgraph Snapshots["snapshots.* (SCD2)"]
        SNAP["snap_locations"]
    end

    subgraph Intermediate["intermediate.* (views)"]
        IWA["int_weather_aqi_hourly"]
        IFA["int_forecast_accuracy"]
    end

    subgraph Marts["marts.* (Star Schema & Marts)"]
        DL["dim_location"]
        DD["dim_date"]
        DT["dim_time"]
        FWD["fact_weather_daily"]
        FWH["fact_weather_hourly"]
        MCA["mart_city_weather_aqi_daily"]
        MFA["mart_forecast_accuracy"]
        MEW["mart_extreme_weather_events"]
    end

    RL --> SL --> SNAP --> DL
    RWD --> SWD
    RWH --> SWH
    RAQ --> SAQ
    SL --> SAQ
    RF --> SF

    SWH & SAQ --> IWA
    SF & IWA & SL --> IFA

    SWD & IWA & DL & DD --> FWD
    IWA & DL & DD & DT --> FWH
    FWD & DL & DD --> MCA
    IFA --> MFA
    FWD & DL & DD --> MEW
```

---

## 5. Verification & Evidence

All checks were executed locally on branch `feat/dbt-star-schema-airflow-cosmos` against live Docker Compose PostgreSQL 16 and MinIO:

| Verification Check | Command | Observed Result |
|---|---|---|
| Dependency lock integrity | `uv lock --check` | `Resolved 99 packages` (exit `0`) |
| Linting & formatting | `make lint` (`ruff check .` & `ruff format --check .`) | `All checks passed!`, `53 files already formatted` (exit `0`) |
| Offline unit test suite | `make test-unit` (`uv run pytest tests/unit -v`) | **`265 passed, 0 failed, 0 skipped`** in `17.50s` (includes 12-contract loader + Gold↔dbt parity check + orchestration/DAG AST checks) |
| Docker Compose validation | `make validate-compose` | Exit `0` for both default stack and `--profile api` |
| Airflow DAG syntax compile | `uv run python -m py_compile orchestration/airflow/dags/*.py` | Exit `0` across all 3 DAGs |
| dbt packages & parsing | `make dbt-deps && make dbt-parse` | `dbt-labs/dbt_utils==1.4.2` installed; `dbt parse` exit `0` |
| Live Docker E2E (Phase 2 + 3) | `make test-integration` on live `postgres:16-alpine` + `minio` | **`11 passed in 23.11s`** (`7/7` Phase 2 E2E + `4/4` Phase 3 dbt build/incremental idempotency/SCD2 snapshot evolution/legacy Flask API compatibility) |
| Docker teardown hygiene | `docker compose --env-file .env.example --profile api down -v --remove-orphans` | Cleanly removed all containers, volumes, and network |

---

## 6. Key Engineering Decisions & Operational Safeguards

1. **Isolated dbt virtualenv inside Airflow 3 container (`/opt/airflow/dbt_venv`)**: Guarantees zero dependency conflicts between `dbt-core==1.12.8` / `dbt-postgres==1.11.0` and Apache Airflow `3.0.6`.
2. **Incremental models with enforced dbt contracts**: `dbt-core 1.12` requires explicit `on_schema_change='append_new_columns'` (or `'fail'`) when combining `materialized='incremental'` with `contract: {enforced: true}`; configured on both `fact_weather_daily` and `fact_weather_hourly`.
3. **Self-contained generic range test**: Kept physical bounds checking in `warehouse/dbt/tests/generic/values_in_range.sql` instead of pulling `dbt-expectations`, avoiding version friction on `dbt-core 1.12` while keeping full coverage.
4. **Backward compatibility with `src/weather_api/app.py`**: Preserved `search_path = public, marts`, `dim_time.time_string` as Postgres `TIME`, and all queried columns in `dim_location`, `dim_date`, `dim_time`, `fact_weather_daily`, and `fact_weather_hourly` — verified directly by live SQL execution inside `test_phase3_dbt_pipeline.py`.

---

## 7. Known Limitations & Handoff to Milestone 04

- **BI dashboard & modernized API deferred to Milestone 04**: `marts.*` tables are ready for direct connection from **Metabase** or **Apache Superset**, and `src/weather_api/` remains on Flask 3 (compatible with the dbt-managed Star Schema) until upgraded in Milestone 04.
- **CI/CD & Elementary Data observability deferred to Milestone 05**: GitHub Actions workflows (`ruff`, `pytest`, `sqlfluff`, `dbt parse/test`) and Elementary anomaly reporting will be wired once BI serving is finalized.
- **Recommended Milestone 04 entry branches**:
  1. `feat/metabase-weather-dashboards`
  2. `feat/api-marts-analytics-endpoints`
