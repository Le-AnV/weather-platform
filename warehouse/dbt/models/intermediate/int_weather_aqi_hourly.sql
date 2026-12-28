WITH canonical_weather AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY location_slug, obs_timestamp_utc
            ORDER BY
                CASE WHEN source = 'open_meteo' THEN 0 ELSE 1 END,
                ingested_at DESC
        ) AS source_rank
    FROM {{ ref('stg_weather_hourly') }}
),

canonical_aqi AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY location_slug, obs_timestamp_utc
            ORDER BY
                CASE WHEN source = 'open_meteo' THEN 0 ELSE 1 END,
                ingested_at DESC
        ) AS source_rank
    FROM {{ ref('stg_air_quality_hourly') }}
)

SELECT
    w.location_slug,
    w.obs_timestamp_utc,
    w.obs_date,
    w.date_id,
    w.obs_hour,
    w.time_id,
    w.source AS primary_source,
    w.conditions,
    w.icon,
    w.weather_code,
    w.temp,
    w.feelslike,
    w.humidity,
    w.dew,
    w.precip,
    w.precipprob,
    w.rain,
    w.snow,
    w.snowdepth,
    w.windgust,
    w.windspeed,
    w.winddir,
    w.pressure,
    w.surface_pressure,
    w.visibility,
    w.cloudcover,
    w.solarradiation,
    w.solarenergy,
    COALESCE(w.uvindex, aq.uv_index) AS uvindex,
    w.severerisk,
    aq.pm2_5,
    aq.pm10,
    aq.carbon_monoxide,
    aq.nitrogen_dioxide,
    aq.sulphur_dioxide,
    aq.ozone,
    aq.us_aqi,
    aq.european_aqi,
    {{ calculate_heat_index_c('w.temp', 'w.humidity') }}::double precision AS heat_index_c,
    CASE
        WHEN aq.us_aqi IS NULL THEN NULL
        WHEN aq.us_aqi <= 50 THEN 'Good'
        WHEN aq.us_aqi <= 100 THEN 'Moderate'
        WHEN aq.us_aqi <= 150 THEN 'Unhealthy for Sensitive Groups'
        WHEN aq.us_aqi <= 200 THEN 'Unhealthy'
        WHEN aq.us_aqi <= 300 THEN 'Very Unhealthy'
        ELSE 'Hazardous'
    END::text AS aqi_category,
    GREATEST(w.ingested_at, COALESCE(aq.ingested_at, w.ingested_at)) AS updated_at
FROM canonical_weather AS w
LEFT JOIN canonical_aqi AS aq
    ON aq.location_slug = w.location_slug
   AND aq.obs_timestamp_utc = w.obs_timestamp_utc
   AND aq.source_rank = 1
WHERE w.source_rank = 1
