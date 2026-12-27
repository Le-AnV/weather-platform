-- =============================================================================
-- 02_create_raw_and_meta_tables.sql
-- Creates pipeline observability (`meta`) and raw landing (`raw`) tables
-- inside `weather_dwh`. Fully idempotent.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- meta.pipeline_runs: execution audit log for all ETL & ingestion runs
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id            TEXT PRIMARY KEY,
    pipeline_name     TEXT NOT NULL,
    source            TEXT NOT NULL,
    location_slug     TEXT,
    target_date       DATE,
    status            TEXT NOT NULL,
    rows_extracted    INTEGER NOT NULL DEFAULT 0,
    rows_loaded       INTEGER NOT NULL DEFAULT 0,
    rows_quarantined  INTEGER NOT NULL DEFAULT 0,
    duration_ms       INTEGER,
    error_message     TEXT,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at       TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_name_started
    ON meta.pipeline_runs (pipeline_name, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status
    ON meta.pipeline_runs (status);

-- -----------------------------------------------------------------------------
-- raw.locations: canonical 25-location catalog snapshot (20 VN + 5 ASEAN)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.locations (
    location_slug  TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    country        TEXT NOT NULL,
    country_code   TEXT NOT NULL CHECK (char_length(country_code) = 2),
    region         TEXT NOT NULL,
    climate_zone   TEXT NOT NULL,
    latitude       DOUBLE PRECISION NOT NULL,
    longitude      DOUBLE PRECISION NOT NULL,
    timezone       TEXT NOT NULL,
    tz_offset      DOUBLE PRECISION NOT NULL,
    is_capital     BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- -----------------------------------------------------------------------------
-- raw.weather_daily: daily weather observations from Open-Meteo / Visual Crossing
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.weather_daily (
    source              TEXT NOT NULL,
    location_slug       TEXT NOT NULL,
    obs_date            DATE NOT NULL,
    conditions          TEXT,
    icon                TEXT,
    description         TEXT,
    weather_code        SMALLINT,
    tempmax             DOUBLE PRECISION,
    tempmin             DOUBLE PRECISION,
    temp                DOUBLE PRECISION,
    feelslikemax        DOUBLE PRECISION,
    feelslikemin        DOUBLE PRECISION,
    feelslike           DOUBLE PRECISION,
    dew                 DOUBLE PRECISION,
    humidity            DOUBLE PRECISION,
    precip              DOUBLE PRECISION,
    precipprob          DOUBLE PRECISION,
    precipcover         DOUBLE PRECISION,
    rain                DOUBLE PRECISION,
    snow                DOUBLE PRECISION,
    snowdepth           DOUBLE PRECISION,
    windgust            DOUBLE PRECISION,
    windspeed           DOUBLE PRECISION,
    winddir             DOUBLE PRECISION,
    pressure            DOUBLE PRECISION,
    cloudcover          DOUBLE PRECISION,
    visibility          DOUBLE PRECISION,
    solarradiation      DOUBLE PRECISION,
    solarenergy         DOUBLE PRECISION,
    uvindex             DOUBLE PRECISION,
    severerisk          DOUBLE PRECISION,
    sunrise             TIME,
    sunset              TIME,
    sunshine_duration   DOUBLE PRECISION,
    daylight_duration   DOUBLE PRECISION,
    moonphase           DOUBLE PRECISION,
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, location_slug, obs_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_weather_daily_loc_date
    ON raw.weather_daily (location_slug, obs_date);

-- -----------------------------------------------------------------------------
-- raw.weather_hourly: hourly weather observations
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.weather_hourly (
    source              TEXT NOT NULL,
    location_slug       TEXT NOT NULL,
    obs_timestamp_utc   TIMESTAMPTZ NOT NULL,
    obs_date            DATE NOT NULL,
    obs_hour            SMALLINT NOT NULL CHECK (obs_hour >= 0 AND obs_hour <= 23),
    conditions          TEXT,
    icon                TEXT,
    weather_code        SMALLINT,
    temp                DOUBLE PRECISION,
    feelslike           DOUBLE PRECISION,
    humidity            DOUBLE PRECISION,
    dew                 DOUBLE PRECISION,
    precip              DOUBLE PRECISION,
    precipprob          DOUBLE PRECISION,
    rain                DOUBLE PRECISION,
    snow                DOUBLE PRECISION,
    snowdepth           DOUBLE PRECISION,
    windgust            DOUBLE PRECISION,
    windspeed           DOUBLE PRECISION,
    winddir             DOUBLE PRECISION,
    pressure            DOUBLE PRECISION,
    surface_pressure    DOUBLE PRECISION,
    visibility          DOUBLE PRECISION,
    cloudcover          DOUBLE PRECISION,
    solarradiation      DOUBLE PRECISION,
    solarenergy         DOUBLE PRECISION,
    uvindex             DOUBLE PRECISION,
    severerisk          DOUBLE PRECISION,
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, location_slug, obs_timestamp_utc)
);

CREATE INDEX IF NOT EXISTS idx_raw_weather_hourly_loc_date
    ON raw.weather_hourly (location_slug, obs_date);

-- -----------------------------------------------------------------------------
-- raw.air_quality_hourly: hourly air quality & UV observations (Open-Meteo AQ)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.air_quality_hourly (
    source              TEXT NOT NULL,
    location_slug       TEXT NOT NULL,
    obs_timestamp_utc   TIMESTAMPTZ NOT NULL,
    obs_date            DATE NOT NULL,
    obs_hour            SMALLINT CHECK (obs_hour >= 0 AND obs_hour <= 23),
    pm2_5               DOUBLE PRECISION,
    pm10                DOUBLE PRECISION,
    carbon_monoxide     DOUBLE PRECISION,
    nitrogen_dioxide    DOUBLE PRECISION,
    sulphur_dioxide     DOUBLE PRECISION,
    ozone               DOUBLE PRECISION,
    uv_index            DOUBLE PRECISION,
    us_aqi              DOUBLE PRECISION,
    european_aqi        DOUBLE PRECISION,
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, location_slug, obs_timestamp_utc)
);

ALTER TABLE raw.air_quality_hourly
    ADD COLUMN IF NOT EXISTS obs_hour SMALLINT CHECK (obs_hour >= 0 AND obs_hour <= 23);

CREATE INDEX IF NOT EXISTS idx_raw_air_quality_hourly_loc_date
    ON raw.air_quality_hourly (location_slug, obs_date);

-- -----------------------------------------------------------------------------
-- raw.weather_forecast_hourly: hourly forecast snapshots for accuracy tracking
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.weather_forecast_hourly (
    source                TEXT NOT NULL,
    location_slug         TEXT NOT NULL,
    forecast_issued_date  DATE NOT NULL,
    target_timestamp_utc  TIMESTAMPTZ NOT NULL,
    lead_hours            SMALLINT,
    temp                  DOUBLE PRECISION,
    feelslike             DOUBLE PRECISION,
    humidity              DOUBLE PRECISION,
    precip                DOUBLE PRECISION,
    precipprob            DOUBLE PRECISION,
    rain                  DOUBLE PRECISION,
    windspeed             DOUBLE PRECISION,
    winddir               DOUBLE PRECISION,
    cloudcover            DOUBLE PRECISION,
    pressure              DOUBLE PRECISION,
    conditions            TEXT,
    weather_code          SMALLINT,
    ingested_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, location_slug, forecast_issued_date, target_timestamp_utc)
);

ALTER TABLE raw.weather_forecast_hourly
    ADD COLUMN IF NOT EXISTS rain DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS weather_code SMALLINT;

CREATE INDEX IF NOT EXISTS idx_raw_weather_forecast_hourly_loc_issued
    ON raw.weather_forecast_hourly (location_slug, forecast_issued_date);
