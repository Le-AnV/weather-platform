{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['location_id', 'date_id'],
        on_schema_change='append_new_columns',
    )
}}

WITH canonical_daily AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY location_slug, obs_date
            ORDER BY
                CASE WHEN source = 'open_meteo' THEN 0 ELSE 1 END,
                ingested_at DESC
        ) AS source_rank
    FROM {{ ref('stg_weather_daily') }}
    {% if is_incremental() %}
        WHERE ingested_at >= (
            SELECT COALESCE(MAX(updated_at) - INTERVAL '2 days', '1900-01-01'::timestamptz)
            FROM {{ this }}
        )
    {% endif %}
),

hourly_agg AS (
    SELECT
        location_slug,
        date_id,
        AVG(pm2_5)::double precision AS avg_pm2_5,
        MAX(us_aqi)::double precision AS max_us_aqi,
        MAX(heat_index_c)::double precision AS heat_index_max,
        MAX(updated_at) AS hourly_updated_at
    FROM {{ ref('int_weather_aqi_hourly') }}
    GROUP BY location_slug, date_id
)

SELECT
    loc.location_id::integer AS location_id,
    d.date_id::integer AS date_id,
    w.source::text AS primary_source,
    w.conditions::text AS conditions,
    w.icon::text AS icon,
    w.description::text AS description,
    w.weather_code::smallint AS weather_code,
    w.tempmax::double precision AS tempmax,
    w.tempmin::double precision AS tempmin,
    w.temp::double precision AS temp,
    w.feelslikemax::double precision AS feelslikemax,
    w.feelslikemin::double precision AS feelslikemin,
    w.feelslike::double precision AS feelslike,
    w.dew::double precision AS dew,
    w.humidity::double precision AS humidity,
    w.precip::double precision AS precip,
    w.precipprob::double precision AS precipprob,
    w.precipcover::double precision AS precipcover,
    w.rain::double precision AS rain,
    w.snow::double precision AS snow,
    w.snowdepth::double precision AS snowdepth,
    w.windgust::double precision AS windgust,
    w.windspeed::double precision AS windspeed,
    w.winddir::double precision AS winddir,
    w.pressure::double precision AS pressure,
    w.cloudcover::double precision AS cloudcover,
    w.visibility::double precision AS visibility,
    w.solarradiation::double precision AS solarradiation,
    w.solarenergy::double precision AS solarenergy,
    w.uvindex::double precision AS uvindex,
    w.severerisk::double precision AS severerisk,
    w.sunrise::time AS sunrise,
    w.sunset::time AS sunset,
    w.moonphase::double precision AS moonphase,
    ha.avg_pm2_5::double precision AS avg_pm2_5,
    ha.max_us_aqi::double precision AS max_us_aqi,
    ha.heat_index_max::double precision AS heat_index_max,
    GREATEST(w.ingested_at, COALESCE(ha.hourly_updated_at, w.ingested_at))::timestamptz AS updated_at
FROM canonical_daily AS w
INNER JOIN {{ ref('dim_location') }} AS loc
    ON loc.location_slug = w.location_slug
INNER JOIN {{ ref('dim_date') }} AS d
    ON d.date_id = w.date_id
LEFT JOIN hourly_agg AS ha
    ON ha.location_slug = w.location_slug
   AND ha.date_id = w.date_id
WHERE w.source_rank = 1
