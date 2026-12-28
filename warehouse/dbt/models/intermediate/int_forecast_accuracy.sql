SELECT
    f.source AS forecast_source,
    f.location_slug,
    loc.name AS resolved_city,
    loc.region,
    loc.climate_zone,
    f.forecast_issued_date,
    f.target_timestamp_utc,
    f.lead_hours,
    CASE
        WHEN f.lead_hours IS NULL THEN 'unknown'
        WHEN f.lead_hours < 24 THEN 'day_1'
        WHEN f.lead_hours < 48 THEN 'day_2'
        WHEN f.lead_hours < 72 THEN 'day_3'
        WHEN f.lead_hours < 96 THEN 'day_4'
        WHEN f.lead_hours < 120 THEN 'day_5'
        WHEN f.lead_hours < 144 THEN 'day_6'
        WHEN f.lead_hours < 168 THEN 'day_7'
        ELSE 'day_8_plus'
    END::text AS lead_day_bucket,
    f.temp AS forecast_temp,
    a.temp AS actual_temp,
    (f.temp - a.temp)::double precision AS temp_error,
    ABS(f.temp - a.temp)::double precision AS abs_temp_error,
    POWER(f.temp - a.temp, 2)::double precision AS sq_temp_error,
    f.humidity AS forecast_humidity,
    a.humidity AS actual_humidity,
    (f.humidity - a.humidity)::double precision AS humidity_error,
    ABS(f.humidity - a.humidity)::double precision AS abs_humidity_error,
    f.precip AS forecast_precip,
    a.precip AS actual_precip,
    (f.precip - a.precip)::double precision AS precip_error,
    ABS(f.precip - a.precip)::double precision AS abs_precip_error,
    f.windspeed AS forecast_windspeed,
    a.windspeed AS actual_windspeed,
    f.weather_code AS forecast_weather_code,
    a.weather_code AS actual_weather_code
FROM {{ ref('stg_weather_forecast_hourly') }} AS f
INNER JOIN {{ ref('int_weather_aqi_hourly') }} AS a
    ON a.location_slug = f.location_slug
   AND a.obs_timestamp_utc = f.target_timestamp_utc
LEFT JOIN {{ ref('stg_locations') }} AS loc
    ON loc.location_slug = f.location_slug
