{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['location_id', 'date_id', 'time_id'],
        on_schema_change='append_new_columns',
    )
}}

SELECT
    loc.location_id::integer AS location_id,
    d.date_id::integer AS date_id,
    t.time_id::smallint AS time_id,
    w.primary_source::text AS primary_source,
    w.obs_timestamp_utc::timestamptz AS obs_timestamp_utc,
    w.conditions::text AS conditions,
    w.icon::text AS icon,
    w.weather_code::smallint AS weather_code,
    w.temp::double precision AS temp,
    w.feelslike::double precision AS feelslike,
    w.humidity::double precision AS humidity,
    w.dew::double precision AS dew,
    w.precip::double precision AS precip,
    w.precipprob::double precision AS precipprob,
    w.rain::double precision AS rain,
    w.snow::double precision AS snow,
    w.snowdepth::double precision AS snowdepth,
    w.windgust::double precision AS windgust,
    w.windspeed::double precision AS windspeed,
    w.winddir::double precision AS winddir,
    w.pressure::double precision AS pressure,
    w.visibility::double precision AS visibility,
    w.cloudcover::double precision AS cloudcover,
    w.solarradiation::double precision AS solarradiation,
    w.solarenergy::double precision AS solarenergy,
    w.uvindex::double precision AS uvindex,
    w.severerisk::double precision AS severerisk,
    w.pm2_5::double precision AS pm2_5,
    w.pm10::double precision AS pm10,
    w.us_aqi::double precision AS us_aqi,
    w.european_aqi::double precision AS european_aqi,
    w.heat_index_c::double precision AS heat_index_c,
    w.aqi_category::text AS aqi_category,
    w.updated_at::timestamptz AS updated_at
FROM {{ ref('int_weather_aqi_hourly') }} AS w
INNER JOIN {{ ref('dim_location') }} AS loc
    ON loc.location_slug = w.location_slug
INNER JOIN {{ ref('dim_date') }} AS d
    ON d.date_id = w.date_id
INNER JOIN {{ ref('dim_time') }} AS t
    ON t.time_id = w.time_id
{% if is_incremental() %}
    WHERE w.updated_at >= (
        SELECT COALESCE(MAX(updated_at) - INTERVAL '2 days', '1900-01-01'::timestamptz)
        FROM {{ this }}
    )
{% endif %}
