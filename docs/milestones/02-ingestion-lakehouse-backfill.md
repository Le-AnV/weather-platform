# Milestone 02 — Multi-Source Ingestion, Data Contracts, Silver Lakehouse & Backfill

| Attribute | Value |
|---|---|
| **Milestone** | `02` — Multi-Source Ingestion, Data Contracts, Silver Lakehouse & Backfill (Phase 2) |
| **Status** | **Implemented (Pending PR on `feat/medallion-ingestion-lakehouse-backfill`)** |
| **Primary Stack** | Python 3.12, `uv`, `httpx`, `tenacity`, `polars==2.2.0`, `pandera[polars]==0.37.1`, `duckdb==2.0.1`, Pydantic v2, `boto3`, MinIO (S3-compatible), PostgreSQL 16 (`psycopg2` `execute_values`), Ruff, Pytest, `moto[s3]` |
| **Target Data Scope** | 25 locations (20 Vietnamese cities + 5 ASEAN capitals) × 2 years of historical weather & air quality data (~900K–1M+ rows, ~40–80 MB Snappy Parquet) + daily 7-day forecast snapshots |

---

## 1. Purpose & Objectives

### Purpose

Bring the Medallion Lakehouse and Warehouse landing layer built in [Milestone 01](./01-platform-foundation.md) to life by delivering a production-grade, end-to-end **Extract → Bronze → Contract Gate → Silver/Quarantine → PostgreSQL `raw.*` → DuckDB Analytics** pipeline capable of both daily incremental runs and resumable 2-year historical backfills across all 25 Vietnam and ASEAN locations.

### Concrete Objectives

1. **Build resilient multi-source ingestion** for Open-Meteo (Historical Weather Archive, 7-day Forecast, Air Quality) and optional Visual Crossing cross-source reconciliation, writing immutable gzipped JSON envelopes to MinIO `bronze/`.
2. **Operationalize declarative YAML Data Contracts** for all Bronze and Silver datasets, validating upstream payload structure for schema drift and enforcing Silver types, physical bounds, catalog integrity, and cross-column invariants via `pandera.polars`.
3. **Eliminate Data Swamp risk via Quarantine routing** — isolating invalid rows with explicit violation reasons into MinIO `quarantine/` while writing valid, Hive-partitioned Snappy Parquet files to `silver/`.
4. **Deliver idempotent bulk loading into PostgreSQL `raw.*`** with full execution auditability in `meta.pipeline_runs` and zero-copy **DuckDB** analytical queries directly over Silver Parquet (both local and S3/MinIO `httpfs`).
5. **Provide a unified, crash-safe CLI (`weather-platform`)** supporting `ingest-daily`, chunked/checkpointed 2-year `backfill`, and `audit-silver`, backed by 100% offline unit tests and live Docker E2E integration tests.

---

## 2. Problems Solved

| Platform Risk / Operational Gap | Impact if Unaddressed | Solution Implemented in Milestone 02 |
|---|---|---|
| Upstream HTTP `429` rate limits, transient `5xx` errors, and network timeouts during multi-city pulls | Aborted ingestion runs or blind hammering of public APIs | Implemented `ResilientHttpClient` ([http_client.py](../../src/weather_platform/ingestion/http_client.py)) wrapping `httpx.Client` with explicit timeouts, configurable pacing (`min_interval_seconds`), and `tenacity` exponential-jitter backoff exclusively for `429`/`5xx`/timeouts/transport errors while failing fast on client `4xx` errors |
| Silent upstream schema drift (renamed fields, missing arrays, mismatched array lengths) | Corrupt transformations or subtle silent nulls downstream | Authored 4 active Bronze YAML contracts under `contracts/bronze/` and `validate_bronze_payload()` ([validators.py](../../src/weather_platform/contracts/validators.py)) to inspect required keys, array alignment, and missing/unexpected fields before Silver transformation |
| Physically impossible measurements or unknown city slugs polluting the Lakehouse | Data Swamp breaking downstream aggregations and BI metrics | Authored 4 active Silver YAML contracts under `contracts/silver/` dynamically compiled into `pandera.polars` schemas (`build_pandera_schema()`), enforcing physical bounds, `config/locations.yaml` slug membership, and cross-column checks (`tempmin <= temp <= tempmax`, `rain <= precip + 0.01`, `lead_hours >= 0`) with automatic routing to `quarantine/` |
| Multi-timezone (`UTC+7`/`UTC+8`) and Southern Hemisphere (`Jakarta`, `-6.2088`) timestamp ambiguity | Off-by-one local calendar dates or misaligned hourly joins across ASEAN cities | Normalized all observation timestamps to UTC (`Datetime("us", "UTC")`) in [transforms.py](../../src/weather_platform/etl/transforms.py) while deriving local `obs_date`, `obs_hour`, and non-negative forecast `lead_hours` using each location's IANA timezone (`zoneinfo.ZoneInfo`) |
| Duplicate records or PostgreSQL `ON CONFLICT` errors when re-running or backfilling overlapping dates | Crashed loads (`ON CONFLICT DO UPDATE command cannot affect row a second time`) or inflated row counts | Added PK deduplication retaining latest `ingested_at` in both Silver partition merges ([silver_pipeline.py](../../src/weather_platform/etl/silver_pipeline.py)) and PostgreSQL batch upserts ([loader.py](../../src/weather_platform/warehouse/loader.py)), paired with natural-key `ON CONFLICT ... DO UPDATE` |
| Long-running 2-year backfill (730 days × 25 cities × 2 sources = 1,200 requests) failing mid-run | Wasted API quota and manual recovery tracking | Built month-aligned `chunk_date_range()`, Bronze `skip_existing=True` pre-HTTP resume check, and atomic JSON checkpointing (`.tmp` → `os.replace`) in [cli.py](../../src/weather_platform/cli.py) |
| Heavyweight warehouse scans just to audit Lakehouse completeness or run ad-hoc Parquet exploration | Unnecessary PostgreSQL I/O before `dbt` modeling | Built `SilverDuckDBAnalytics` ([duckdb_queries.py](../../src/weather_platform/analytics/duckdb_queries.py)) for direct read-only SQL over Hive-partitioned Silver Parquet (local disk or MinIO S3 via `httpfs`) returning zero-copy Polars DataFrames |
| Credential leakage of `VISUALCROSSING_API_KEY` in error traces or `meta.pipeline_runs` | Exposed secrets in logs and database audit tables | Added `sanitize_url_for_logging()` in `http_client.py` and regex query redaction (`_SECRET_QUERY_RE`) in `cli.py` so API keys never appear in logs or audit rows |

---

## 3. What Was Delivered

### 3.1 Dependency, Packaging & Additive Schema Upgrades

- **[pyproject.toml](../../pyproject.toml)** & **`uv.lock`** (58 resolved packages):
  - Added `pandera[polars]>=0.20` (resolved `0.37.1`) and `duckdb>=1.1` (resolved `2.0.1`) alongside `polars>=1.0` (resolved `2.2.0`).
  - Added `[project.scripts]` CLI entry point `weather-platform = "weather_platform.cli:main"`.
  - Registered `integration` marker in `[tool.pytest.ini_options]`.
- **[infra/docker/airflow/Dockerfile](../../infra/docker/airflow/Dockerfile)**: Added `pandera[polars]>=0.20` and `duckdb>=1.1` to the container image while preserving `--no-deps` installation of `weather_platform` so Apache Airflow 2.10.5's pinned `SQLAlchemy <2.0` stays intact.
- **[infra/postgres/init/02_create_raw_and_meta_tables.sql](../../infra/postgres/init/02_create_raw_and_meta_tables.sql)**: Additive, 100% idempotent upgrades (`CREATE TABLE IF NOT EXISTS` + `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`):
  - Added `obs_hour SMALLINT CHECK (obs_hour >= 0 AND obs_hour <= 23)` to `raw.air_quality_hourly` for 1-to-1 structural symmetry with `raw.weather_hourly`.
  - Added `rain DOUBLE PRECISION` and `weather_code SMALLINT` to `raw.weather_forecast_hourly` to support rainfall and WMO weather-condition forecast verification.
- **[src/weather_platform/storage.py](../../src/weather_platform/storage.py)**: Added `ObjectStorageClient.get_bytes(bucket, key) -> bytes` (closing S3 `StreamingBody` in `finally`) and refactored `get_json_gz()` to reuse it cleanly.
- **[Makefile](../../Makefile)**: Added `make test-unit` (`uv run pytest tests/unit -v`) and `make test-integration` (`uv run pytest tests/integration -v -m integration`).

### 3.2 Multi-Source Bronze Ingestion (`src/weather_platform/ingestion/`)

| Module | Key Public Components | Responsibility |
|---|---|---|
| [http_client.py](../../src/weather_platform/ingestion/http_client.py) | `ResilientHttpClient`, `is_retryable_status()`, `is_retryable_exception()`, `sanitize_url_for_logging()` | Injectable `httpx.Client` wrapper (supports `httpx.MockTransport`), explicit timeouts (`30.0s`), configurable request pacing (`min_interval_seconds`), `tenacity` exponential-jitter retry for `429`/`5xx`/timeouts/transport errors, fail-fast on non-retryable `4xx` |
| [open_meteo.py](../../src/weather_platform/ingestion/open_meteo.py) | `OpenMeteoClient`, `chunk_date_range()`, `OpenMeteoAPIError` | Queries all 3 Open-Meteo endpoints in metric units (`celsius`, `kmh`, `mm`) with IANA `timezone=location.timezone`: Historical Archive (20 daily + 16 hourly variables), 7-day Forecast (11 hourly variables), and Air Quality (9 hourly pollutant/AQI/UV variables); month-aligned chunking (`max_days=31`) |
| [visual_crossing.py](../../src/weather_platform/ingestion/visual_crossing.py) | `VisualCrossingClient`, `VisualCrossingNotConfiguredError` | Optional cross-source reconciliation client; exposes `is_configured` and `fetch_weather_if_configured()` (logs warning and safely skips when `VISUALCROSSING_API_KEY` is unset; never logs API keys) |
| [bronze_writer.py](../../src/weather_platform/ingestion/bronze_writer.py) | `BronzeWriteResult`, `build_bronze_filename()`, `build_bronze_envelope()`, `write_bronze_payload()`, `ingest_open_meteo_weather_chunk()`, `ingest_open_meteo_air_quality_chunk()`, `ingest_open_meteo_forecast()`, `ingest_visual_crossing_chunk()` | Wraps raw payloads in `{"_metadata": {...}, "payload": ...}` envelopes, writes `.json.gz` objects to `bronze/`, and checks `object_exists()` before HTTP fetches when `skip_existing=True` for resumable, immutable backfills |

### 3.3 Declarative YAML Data Contracts & Contracts Package

- **4 Active Bronze Contracts (`version: "1.0.0"`, `status: active`)**:
  - [open_meteo_weather.yaml](../../contracts/bronze/open_meteo_weather.yaml)
  - [open_meteo_forecast.yaml](../../contracts/bronze/open_meteo_forecast.yaml)
  - [open_meteo_air_quality.yaml](../../contracts/bronze/open_meteo_air_quality.yaml)
  - [visual_crossing_weather.yaml](../../contracts/bronze/visual_crossing_weather.yaml)
- **4 Active Silver Contracts (`version: "1.0.0"`, `status: active`, 100% aligned with `02_create_raw_and_meta_tables.sql`)**:
  - [weather_daily.yaml](../../contracts/silver/weather_daily.yaml) (37 columns)
  - [weather_hourly.yaml](../../contracts/silver/weather_hourly.yaml) (29 columns)
  - [air_quality_hourly.yaml](../../contracts/silver/air_quality_hourly.yaml) (15 columns, including `obs_hour`)
  - [weather_forecast_hourly.yaml](../../contracts/silver/weather_forecast_hourly.yaml) (18 columns, including `rain`, `weather_code`)
- **Contracts Package (`src/weather_platform/contracts/`)**:
  - [loader.py](../../src/weather_platform/contracts/loader.py): Pydantic v2 models (`DataContract`, `ColumnSpec`, `BoundsSpec`, `ContractMetadata`, `StorageSpec`, `QualityRuleSpec`, `SlaSpec`, `QuarantineSpec`, `EvolutionPolicySpec`), `load_contract()`, `load_all_contracts()`, `resolve_contracts_dir()`.
  - [validators.py](../../src/weather_platform/contracts/validators.py): `unwrap_bronze_payload()`, `validate_bronze_payload()`, `build_pandera_schema()`, `validate_silver_dataframe()` — dynamically compiles Silver YAML contracts into `pandera.polars` schemas, splits valid rows vs. `quarantined_rows` (annotated with `violation_reasons`), deduplicates PKs keeping latest `ingested_at`, and evaluates `sla_breached`.

### 3.4 Polars Transformers & Pandera Silver/Quarantine Pipeline (`src/weather_platform/etl/`)

- **[transforms.py](../../src/weather_platform/etl/transforms.py)**:
  - `WMO_WEATHER_CODE_MAP` and `map_wmo_weather_code()` mapping WMO interpretation codes (`0–99`) into human-readable `conditions` and `icon` tokens.
  - Four Polars transformers: `transform_open_meteo_weather()`, `transform_open_meteo_air_quality()`, `transform_open_meteo_forecast()` (computing `lead_hours` from `00:00` local time on `forecast_issued_date`), and `transform_visual_crossing_weather()`.
  - Timezone-aware UTC conversion (`Datetime("us", "UTC")`) across `Asia/Ho_Chi_Minh`, `Asia/Bangkok`, `Asia/Jakarta`, `Asia/Singapore`, `Asia/Kuala_Lumpur`, and `Asia/Manila` while preserving accurate local `obs_date` and `obs_hour`.
- **[silver_pipeline.py](../../src/weather_platform/etl/silver_pipeline.py)**:
  - `BronzeContractError`, `ContractSlaBreachError`, `SilverBatchResult`, `process_dataframe_to_silver()`, `process_bronze_key_to_silver()`.
  - Enforces Bronze contract validation, runs Polars transformation and Pandera Silver validation, persists quarantined rows to `quarantine/` **before** raising on SLA breach, and writes Hive-partitioned Snappy Parquet (`{dataset}/year={YYYY}/month={MM}/location={slug}/data.parquet`) with idempotent partition merge-deduplication by PK.

### 3.5 PostgreSQL `raw.*` Idempotent Bulk Loader & DuckDB Silver Analytics

- **[src/weather_platform/warehouse/loader.py](../../src/weather_platform/warehouse/loader.py)**:
  - `RawTableSpec`, `RAW_TABLE_SPECS`, `SILVER_DATASET_SPECS`, `ALLOWED_TABLES`, `LoadResult`.
  - `build_upsert_sql()` (table/column allowlist against SQL injection, supporting `ON CONFLICT ... DO UPDATE SET` and `DO NOTHING`), `sanitize_row_values()` (normalizing `NaN`, `+/-Inf`, non-finite `Decimal`, and Polars nulls to SQL `NULL`).
  - `upsert_locations()` (loads 25-location `LocationCatalog` into `raw.locations`), `load_silver_dataframe()` (deduplicates batch PKs, chunks `psycopg2.extras.execute_values` with `batch_size=2000`), `load_silver_parquet_keys()` (reads Silver Parquet via `ObjectStorageClient.get_bytes()`), and `record_pipeline_run_audit()` (writes execution metrics to `meta.pipeline_runs`).
- **[src/weather_platform/analytics/duckdb_queries.py](../../src/weather_platform/analytics/duckdb_queries.py)**:
  - `SilverDuckDBAnalytics` supporting both **local directory mode** (`local_root`) and **S3/MinIO mode** (`storage_settings` configuring DuckDB `httpfs` with `url_style="path"`).
  - Read-only SQL guard (`validate_read_only_sql()` blocking writes, DDL, and multi-statement queries) and built-in analytical queries: `dataset_summary()`, `location_completeness()`, `city_climate_aqi_overview()`, `query()`, and `register_views()`.

### 3.6 Unified Ingestion, Backfill & Audit CLI (`src/weather_platform/cli.py`)

Exposed as `weather-platform` (and `python -m weather_platform.cli`), built solely with stdlib `argparse` and full dependency injection for offline testability:

| Subcommand | Purpose & Key Flags |
|---|---|
| `ingest-daily` | Runs daily incremental pipeline (`upsert_locations` → Bronze → Silver/Quarantine → `raw.*` upsert → `meta.pipeline_runs` audit). Flags: `--target-date`, `--locations`, `--sources` (`weather,forecast,air_quality,visual_crossing`), `--forecast-issued-date`, `--skip-existing`/`--overwrite`, `--skip-db`, `--dry-run`, `--fail-on-sla-breach`/`--no-fail-on-sla-breach`, `--min-interval`. |
| `backfill` | Runs chunked, resumable multi-year historical backfill with per-`(source, location, chunk)` error isolation and atomic JSON checkpoints. Flags: `--start-date`, `--end-date`, `--locations`, `--sources` (`weather,air_quality,visual_crossing`), `--chunk-days` (default `31`), `--checkpoint-file`, `--skip-existing`/`--overwrite`, `--skip-db`, `--dry-run`, `--min-interval` (default `0.2`). |
| `audit-silver` | Queries Silver Hive-partitioned Parquet directly via DuckDB and prints `dataset_summary`, `location_completeness`, and `city_climate_aqi_overview`. Flags: `--datasets`, `--local-root`, `--json`. |

**Representative CLI commands:**

```bash
# Inspect CLI options
uv run weather-platform --help

# Plan a 2-year backfill across all 25 locations without side effects
uv run weather-platform backfill \
  --start-date 2025-01-01 --end-date 2026-12-31 --dry-run

# Run resumable backfill with checkpointing and conservative pacing
uv run weather-platform backfill \
  --start-date 2025-01-01 --end-date 2026-12-31 \
  --checkpoint-file data/backfill_checkpoint.json \
  --min-interval 0.5

# Run daily incremental ingestion (weather + 7-day forecast + air quality)
uv run weather-platform ingest-daily --target-date 2026-12-26

# Audit Silver Lakehouse completeness via DuckDB (JSON output)
uv run weather-platform audit-silver --json
```

---

## 4. Architecture & Data Design

### 4.1 End-to-End Medallion Ingestion & Lakehouse Pipeline

```mermaid
flowchart LR
    subgraph Sources["Upstream APIs"]
        OMW["Open-Meteo Weather\n(Archive & 7d Forecast)"]
        OMAQ["Open-Meteo Air Quality\n(PM2.5, PM10, AQI, UV)"]
        VC["Visual Crossing API\n(Optional Reconciliation)"]
    end

    subgraph Bronze["MinIO Bronze (Immutable Raw)"]
        HTTP["ResilientHttpClient\n(httpx + tenacity + pacing)"]
        BR["bronze/\nsource=.../location=.../dt=.../*.json.gz\n(Envelope: _metadata + payload)"]
        HTTP --> BR
    end

    subgraph Gate["Contracts & Polars Transform"]
        BC["Bronze Contract Check\n(Schema Drift Detection)"]
        TF["Polars Transformers\n(WMO Map + IANA UTC/Local)"]
        SC["Pandera Silver Gate\n(YAML Bounds + Cross-Column + Catalog)"]
        BC --> TF --> SC
    end

    subgraph Lakehouse["MinIO Silver & Quarantine"]
        SV["silver/\ndataset/year=YYYY/month=MM/location=.../data.parquet\n(Hive-Partitioned Snappy Parquet)"]
        QR["quarantine/\nsource=.../location=.../dt=.../run_id=....json.gz\n(Violations + Reasons)"]
    end

    subgraph Serving["Warehouse & Ad-Hoc Analytics"]
        PG["PostgreSQL 16 raw.*\n(Idempotent execute_values Upsert)"]
        META["PostgreSQL 16 meta.pipeline_runs\n(Extracted, Loaded, Quarantined, ms)"]
        DK["DuckDB Silver Analytics\n(Local / S3 httpfs -> Zero-Copy Polars)"]
    end

    OMW --> HTTP
    OMAQ --> HTTP
    VC -.-> HTTP
    BR --> BC
    SC -->|"Valid Rows"| SV
    SC -->|"Invalid Rows"| QR
    SV -->|"Batch PK Dedup + Upsert"| PG
    SV -.->|"Direct Parquet Read"| DK
    PG -.->|"Audit"| META
    QR -.->|"Audit"| META
```

### 4.2 Resumable 2-Year Historical Backfill Flow

```mermaid
flowchart TD
    START["CLI: weather-platform backfill\n(--start-date, --end-date, --chunk-days=31)"] --> LOC["Upsert 25 Locations\nconfig/locations.yaml -> raw.locations"]
    LOC --> PLAN["chunk_date_range()\n24 Monthly Chunks x 25 Locations x Sources"]
    PLAN --> CKPT{"Atomic Checkpoint\nChunk Already Completed?"}
    CKPT -->|"Yes"| SKIP1["Skip Chunk\n(0 HTTP Calls)"]
    CKPT -->|"No"| BRCHK{"Bronze Object Exists?\n(skip_existing=True)"}
    BRCHK -->|"Yes"| READBR["Reuse Existing Bronze .json.gz\n(0 HTTP Calls)"]
    BRCHK -->|"No"| FETCH["Rate-Limited HTTP Fetch\n(tenacity retry on 429/5xx)"]
    FETCH --> WRITEBR["Write Bronze Envelope .json.gz"]
    WRITEBR --> READBR
    READBR --> SILVER["Bronze Check -> Polars Transform\n-> Pandera Silver Gate"]
    SILVER --> QUAR["Write Invalid Rows -> quarantine/\n(Check SLA Breach)"]
    QUAR --> PARQ["Merge-Dedup & Write Snappy Parquet\n-> silver/year=.../month=.../location=..."]
    PARQ --> UPSERT["Idempotent Bulk Upsert -> raw.*\n(execute_values ON CONFLICT)"]
    UPSERT --> AUDIT["Record Run Metrics -> meta.pipeline_runs"]
    AUDIT --> SAVE["Save Atomic Checkpoint\n(.tmp -> os.replace)"]
    SAVE --> NEXT["Next Chunk (Isolated Error Handling)"]
    SKIP1 --> NEXT
```

### 4.3 Silver Datasets & Data Contract Matrix

| Silver Dataset | Warehouse Target | Columns | Primary Key | Hive Partition Template (`silver/`) | SLA Rules (`freshness` / `completeness` / `max_quarantine`) | Key Cross-Column & Catalog Rules |
|---|---|---:|---|---|---|---|
| `weather_daily` | `raw.weather_daily` | 37 | `(source, location_slug, obs_date)` | `weather_daily/year={YYYY}/month={MM}/location={location_slug}/data.parquet` | `26h` / `>= 98%` / `<= 5%` | `location_slug` in `locations.yaml`; `tempmin <= temp <= tempmax` (`0.01°C` tol.); `rain <= precip + 0.01` |
| `weather_hourly` | `raw.weather_hourly` | 29 | `(source, location_slug, obs_timestamp_utc)` | `weather_hourly/year={YYYY}/month={MM}/location={location_slug}/data.parquet` | `26h` / `>= 98%` / `<= 5%` | `location_slug` in `locations.yaml`; `obs_hour` in `[0, 23]`; `rain <= precip + 0.01`; `surface_pressure` `[700, 1085]` hPa (highlands) |
| `air_quality_hourly` | `raw.air_quality_hourly` | 15 | `(source, location_slug, obs_timestamp_utc)` | `air_quality_hourly/year={YYYY}/month={MM}/location={location_slug}/data.parquet` | `26h` / `>= 95%` / `<= 5%` | `location_slug` in `locations.yaml`; `obs_hour` in `[0, 23]`; non-negative pollutant/AQI/UV physical bounds |
| `weather_forecast_hourly` | `raw.weather_forecast_hourly` | 18 | `(source, location_slug, forecast_issued_date, target_timestamp_utc)` | `weather_forecast_hourly/year={YYYY}/month={MM}/location={location_slug}/data.parquet` | `24h` / `>= 98%` / `<= 5%` | `location_slug` in `locations.yaml`; `lead_hours >= 0` (`[0, 384]`); `rain <= precip + 0.01` |

---

## 5. Verification & Evidence

All static checks, 252 offline unit tests, CLI dry-run checks, and live Docker E2E integration tests against real PostgreSQL 16 and MinIO containers were verified independently with zero failures and zero skipped unit tests:

| Verification Check | Command Executed | Status | Observed Evidence |
|---|---|---|---|
| **Git & Security Hygiene** | `git branch --show-current`, `git status --short` | **PASS** | Branch `feat/medallion-ingestion-lakehouse-backfill` cleanly based on `29be043`; `.env`, `AGENTS.md`, and `.agents/` untracked/ignored |
| **Dependency Lock (`uv`)** | `uv lock --check` | **PASS** | `Resolved 58 packages in 4ms` (exit `0`) |
| **Lint & Format** | `make lint` (`uv run ruff check . && uv run ruff format --check .`) | **PASS** | `All checks passed!`, `47 files already formatted` (exit `0`) |
| **Offline Unit Test Suite** | `make test-unit` (`uv run pytest tests/unit -v`) | **PASS** | **`252 passed, 0 failed, 0 skipped`** in **`16.96s`** across 11 unit test modules (config, locations, storage, db/logging, normalizers, ingestion, contracts, silver pipeline, warehouse loader, DuckDB analytics, CLI) |
| **Docker Compose Config** | `make validate-compose` | **PASS** | Valid for both default stack and `--profile api` (exit `0`) |
| **CLI Help & 2-Year Dry-Run** | `uv run weather-platform --help` & `uv run weather-platform backfill --start-date 2025-01-01 --end-date 2026-12-31 --dry-run` | **PASS** | All 3 subcommands exposed (`ingest-daily`, `backfill`, `audit-silver`); 730-day plan = 24 chunks × 25 locations × 2 sources = **`1,200` HTTP requests** (estimated `240s` pacing at `0.2s`), zero side effects |
| **Live Docker Stack Startup** | `docker compose --env-file .env.example up -d postgres minio minio-init` | **PASS** | `postgres=healthy` (6s), `minio=healthy` (6s), `minio-init=Exited (0)` |
| **Live E2E Integration Suite** | `uv run pytest tests/integration/test_phase2_e2e_pipeline.py -v -m integration` (against live Postgres 16 + MinIO) | **PASS** | **`7/7 passed`** in **`2.47s`** — verified 25-location upsert, Bronze `.json.gz`, Silver Snappy Parquet, Quarantine routing, idempotent re-run (`0` HTTP calls & identical `raw.*` counts), `meta.pipeline_runs` audit rows, and DuckDB local + `httpfs` S3 queries |
| **Docker Environment Cleanup** | `docker compose --env-file .env.example --profile api down -v --remove-orphans` | **PASS** | `0` leftover containers and `0` leftover volumes |
| **8 YAML Contracts ↔ SQL DDL** | Cross-validation of `load_all_contracts()` ↔ `02_create_raw_and_meta_tables.sql` ↔ `RAW_TABLE_SPECS` + `py_compile` | **PASS** | `4/4` Bronze & `4/4` Silver contracts (`v1.0.0`, `active`) match **100%** of column names, column order, and PKs (`37`, `29`, `15`, `18` cols); `py_compile` clean across **`41/41`** Python files |

---

## 6. Key Engineering Decisions & Operational Safeguards

1. **Zero-copy DuckDB → Polars via Arrow PyCapsule (no `pyarrow` dependency)**: `SilverDuckDBAnalytics` converts DuckDB query relations directly into Polars DataFrames using the Arrow C Data Interface (`pl.from_arrow(rel.arrow())` / Arrow PyCapsule protocol), keeping the dependency tree lean and Docker images fast to build without pulling in `pyarrow`.
2. **100% offline ingestion testing via `httpx.MockTransport`**: Rather than introducing extra mocking libraries (`respx`, `responses`), `ResilientHttpClient` accepts an injectable `httpx.BaseTransport` plus injectable `sleep_fn`/`clock_fn`, allowing full verification of `429`/`503` retries, fail-fast `400` handling, and request pacing in milliseconds.
3. **Batch PK deduplication before PostgreSQL `ON CONFLICT` upserts**: PostgreSQL raises a cardinality violation if a single `INSERT ... ON CONFLICT DO UPDATE` statement attempts to update the same primary key twice. `load_silver_dataframe()` deduplicates each batch by natural PK (retaining the latest `ingested_at`) prior to `execute_values`, making overlapping chunks unconditionally safe.
4. **Quarantine-before-raise invariant on SLA breaches**: Whenever invalid rows are detected in `process_dataframe_to_silver()`, the pipeline **always** persists the annotated invalid records to `quarantine/` first before raising `ContractSlaBreachError` (when `quarantined_ratio > max_quarantine_ratio`), guaranteeing forensic evidence is never lost when a batch fails.
5. **Crash-safe atomic JSON checkpointing**: `weather-platform backfill --checkpoint-file` writes checkpoint state to a sibling `.tmp` file and commits it with `os.replace()`, preventing truncated checkpoint JSON files if a multi-hour backfill is interrupted (`SIGINT`/power loss).
6. **Defense-in-depth secret redaction**: Both `http_client.py` (`sanitize_url_for_logging`) and `cli.py` (`_SECRET_QUERY_RE`) strip query parameters such as `key`, `api_key`, `token`, `secret`, and `password` before emitting structured JSON logs or storing `error_message` in `meta.pipeline_runs`.
7. **Airflow ORM stability**: Keeping `weather_platform` installed with `--no-deps` in `infra/docker/airflow/Dockerfile` ensures `pandera` and `duckdb` coexist cleanly inside the Airflow container without upgrading Airflow 2.10.5's pinned `SQLAlchemy <2.0`.

---

## 7. Known Limitations & Handoff to Milestone 03

- **Warehouse transformation layers (`staging`, `intermediate`, `marts`) intentionally deferred**: Milestone 02 populates `raw.*` and `meta.pipeline_runs`; modeling the Kimball Star Schema, SCD Type 2 `dim_location` snapshots, and analytical Data Marts (`mart_city_weather_aqi_daily`, `mart_forecast_accuracy`, `mart_extreme_weather_events`) belongs to `dbt-core` in Milestone 03.
- **No scheduled Airflow ingestion DAG yet**: Only `platform_healthcheck` currently runs in Airflow; daily ingestion and backfill are currently invoked through `weather-platform` CLI and will be wrapped into Airflow **Dynamic Task Mapping** + **Datasets** + **`astronomer-cosmos`** DAGs in Milestone 03.
- **Live 2-year backfill operational note**: Executing all 1,200 live requests against Open-Meteo's public free tier should use `--checkpoint-file` and a conservative `--min-interval` (e.g., `0.5`–`1.0s` depending on Open-Meteo fair-use rate limits) so transient `429` responses back off cleanly and interrupted runs resume without re-fetching completed chunks.
- **Gold Data Contracts (`contracts/gold/`)**: Deferred to Milestone 03 alongside `dbt` model contracts (`enforced: true`).
- **Recommended Milestone 03 entry branches**:
  1. `feat/dbt-star-schema-marts`
  2. `feat/dbt-location-scd2-snapshots`
  3. `feat/airflow-cosmos-orchestration`
