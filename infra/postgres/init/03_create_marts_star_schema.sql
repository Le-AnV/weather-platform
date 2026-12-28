-- =============================================================================
-- 03_create_marts_star_schema.sql
-- Ensures the `snapshots` schema exists alongside `staging`, `intermediate`,
-- and `marts` inside `weather_dwh`.
--
-- Starting in Milestone 03, `warehouse/dbt/` (`dbt-core` + `dbt-postgres`) is
-- the single DDL owner of `staging`, `intermediate`, `marts`, and `snapshots`
-- (including the Kimball Star Schema `dim_location`, `dim_date`, `dim_time`,
-- `fact_weather_daily`, `fact_weather_hourly`, SCD Type 2 `snap_locations`,
-- and analytical Data Marts).
--
-- Pre-creating hard PostgreSQL FOREIGN KEY constraints in `marts` is
-- intentionally removed here so `dbt build` can replace/rebuild dimensional
-- models cleanly without DROP ... CASCADE conflicts while preserving full
-- query compatibility with `src/weather_api/app.py`.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS snapshots;
