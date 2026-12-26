-- =============================================================================
-- 01_init_databases_and_schemas.sql
-- Executed by PostgreSQL entrypoint against POSTGRES_DB (default: weather_dwh).
-- 1) Idempotently creates the separate `airflow` metadata database.
-- 2) Creates Medallion & metadata schemas in `weather_dwh`.
-- =============================================================================

SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS meta;

-- Allow unqualified dashboard/legacy reads to resolve marts.* while keeping
-- public first for any default object creation.
SELECT format('ALTER DATABASE %I SET search_path TO public, marts', current_database())\gexec
