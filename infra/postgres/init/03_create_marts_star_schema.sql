-- =============================================================================
-- 03_create_marts_star_schema.sql
-- Creates the analytical Star Schema in `marts` using clean `location_id`
-- foreign keys across fact tables. Fully idempotent.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- marts.dim_location
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS marts.dim_location (
    location_id       SERIAL PRIMARY KEY,
    location_slug     TEXT UNIQUE,
    address           TEXT UNIQUE,
    resolved_city     TEXT,
    resolved_country  TEXT,
    region            TEXT,
    climate_zone      TEXT,
    latitude          DOUBLE PRECISION,
    longitude         DOUBLE PRECISION,
    timezone          TEXT,
    tzoffset          DOUBLE PRECISION,
    is_capital        BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- -----------------------------------------------------------------------------
-- marts.dim_date
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS marts.dim_date (
    date_id     INTEGER PRIMARY KEY,
    full_date   DATE,
    year        SMALLINT NOT NULL,
    month       SMALLINT NOT NULL CHECK (month >= 1 AND month <= 12),
    day         SMALLINT NOT NULL CHECK (day >= 1 AND day <= 31),
    day_name    TEXT NOT NULL,
    is_weekend  BOOLEAN NOT NULL DEFAULT FALSE
);

-- -----------------------------------------------------------------------------
-- marts.dim_time
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS marts.dim_time (
    time_id       SMALLINT PRIMARY KEY CHECK (time_id >= 0 AND time_id <= 23),
    time_string   TIME NOT NULL,
    part_of_date  TEXT NOT NULL
);

-- -----------------------------------------------------------------------------
-- marts.fact_weather_daily
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS marts.fact_weather_daily (
    daily_fact_id   BIGSERIAL PRIMARY KEY,
    location_id     INTEGER NOT NULL REFERENCES marts.dim_location (location_id) ON DELETE CASCADE,
    date_id         INTEGER NOT NULL REFERENCES marts.dim_date (date_id) ON DELETE CASCADE,
    conditions      TEXT,
    icon            TEXT,
    description     TEXT,
    tempmax         DOUBLE PRECISION,
    tempmin         DOUBLE PRECISION,
    temp            DOUBLE PRECISION,
    feelslikemax    DOUBLE PRECISION,
    feelslikemin    DOUBLE PRECISION,
    feelslike       DOUBLE PRECISION,
    dew             DOUBLE PRECISION,
    humidity        DOUBLE PRECISION,
    precip          DOUBLE PRECISION,
    precipprob      DOUBLE PRECISION,
    precipcover     DOUBLE PRECISION,
    snow            DOUBLE PRECISION,
    snowdepth       DOUBLE PRECISION,
    windgust        DOUBLE PRECISION,
    windspeed       DOUBLE PRECISION,
    winddir         DOUBLE PRECISION,
    pressure        DOUBLE PRECISION,
    cloudcover      DOUBLE PRECISION,
    visibility      DOUBLE PRECISION,
    solarradiation  DOUBLE PRECISION,
    solarenergy     DOUBLE PRECISION,
    uvindex         DOUBLE PRECISION,
    severerisk      DOUBLE PRECISION,
    sunrise         TIME,
    sunset          TIME,
    moonphase       DOUBLE PRECISION,
    avg_pm2_5       DOUBLE PRECISION,
    max_us_aqi      DOUBLE PRECISION,
    heat_index_max  DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fact_weather_daily_loc_date UNIQUE (location_id, date_id)
);

CREATE INDEX IF NOT EXISTS idx_fact_weather_daily_loc_date
    ON marts.fact_weather_daily (location_id, date_id);

CREATE INDEX IF NOT EXISTS idx_fact_weather_daily_date
    ON marts.fact_weather_daily (date_id);

-- -----------------------------------------------------------------------------
-- marts.fact_weather_hourly
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS marts.fact_weather_hourly (
    hourly_fact_id  BIGSERIAL PRIMARY KEY,
    location_id     INTEGER NOT NULL REFERENCES marts.dim_location (location_id) ON DELETE CASCADE,
    date_id         INTEGER NOT NULL REFERENCES marts.dim_date (date_id) ON DELETE CASCADE,
    time_id         SMALLINT NOT NULL REFERENCES marts.dim_time (time_id) ON DELETE CASCADE,
    conditions      TEXT,
    icon            TEXT,
    temp            DOUBLE PRECISION,
    feelslike       DOUBLE PRECISION,
    humidity        DOUBLE PRECISION,
    dew             DOUBLE PRECISION,
    precip          DOUBLE PRECISION,
    precipprob      DOUBLE PRECISION,
    snow            DOUBLE PRECISION,
    snowdepth       DOUBLE PRECISION,
    windgust        DOUBLE PRECISION,
    windspeed       DOUBLE PRECISION,
    winddir         DOUBLE PRECISION,
    pressure        DOUBLE PRECISION,
    visibility      DOUBLE PRECISION,
    cloudcover      DOUBLE PRECISION,
    solarradiation  DOUBLE PRECISION,
    solarenergy     DOUBLE PRECISION,
    uvindex         DOUBLE PRECISION,
    severerisk      DOUBLE PRECISION,
    pm2_5           DOUBLE PRECISION,
    pm10            DOUBLE PRECISION,
    us_aqi          DOUBLE PRECISION,
    european_aqi    DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fact_weather_hourly_loc_date_time UNIQUE (location_id, date_id, time_id)
);

CREATE INDEX IF NOT EXISTS idx_fact_weather_hourly_loc_date
    ON marts.fact_weather_hourly (location_id, date_id);

CREATE INDEX IF NOT EXISTS idx_fact_weather_hourly_date_time
    ON marts.fact_weather_hourly (date_id, time_id);
