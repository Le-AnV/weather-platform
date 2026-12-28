WITH daily_base AS (
    SELECT
        loc.location_slug,
        loc.resolved_city,
        loc.resolved_country,
        loc.region,
        d.date_id,
        d.full_date AS obs_date,
        f.tempmax,
        f.precip,
        f.windgust,
        f.max_us_aqi
    FROM {{ ref('fact_weather_daily') }} AS f
    INNER JOIN {{ ref('dim_location') }} AS loc
        ON loc.location_id = f.location_id
    INNER JOIN {{ ref('dim_date') }} AS d
        ON d.date_id = f.date_id
)

SELECT
    location_slug,
    resolved_city,
    resolved_country,
    region,
    date_id,
    obs_date,
    'extreme_heat'::text AS event_type,
    CASE
        WHEN tempmax >= 40.0 THEN 'severe'
        WHEN tempmax >= 38.5 THEN 'high'
        ELSE 'moderate'
    END::text AS severity,
    'tempmax_c'::text AS metric_name,
    tempmax::double precision AS metric_value,
    37.0::double precision AS threshold_value
FROM daily_base
WHERE tempmax >= 37.0

UNION ALL

SELECT
    location_slug,
    resolved_city,
    resolved_country,
    region,
    date_id,
    obs_date,
    'heavy_rainfall'::text AS event_type,
    CASE
        WHEN precip >= 100.0 THEN 'severe'
        WHEN precip >= 75.0 THEN 'high'
        ELSE 'moderate'
    END::text AS severity,
    'precip_mm'::text AS metric_name,
    precip::double precision AS metric_value,
    50.0::double precision AS threshold_value
FROM daily_base
WHERE precip >= 50.0

UNION ALL

SELECT
    location_slug,
    resolved_city,
    resolved_country,
    region,
    date_id,
    obs_date,
    'high_wind'::text AS event_type,
    CASE
        WHEN windgust >= 90.0 THEN 'severe'
        WHEN windgust >= 75.0 THEN 'high'
        ELSE 'moderate'
    END::text AS severity,
    'windgust_kmh'::text AS metric_name,
    windgust::double precision AS metric_value,
    60.0::double precision AS threshold_value
FROM daily_base
WHERE windgust >= 60.0

UNION ALL

SELECT
    location_slug,
    resolved_city,
    resolved_country,
    region,
    date_id,
    obs_date,
    'hazardous_air_quality'::text AS event_type,
    CASE
        WHEN max_us_aqi >= 200.0 THEN 'severe'
        WHEN max_us_aqi >= 175.0 THEN 'high'
        ELSE 'moderate'
    END::text AS severity,
    'max_us_aqi'::text AS metric_name,
    max_us_aqi::double precision AS metric_value,
    150.0::double precision AS threshold_value
FROM daily_base
WHERE max_us_aqi >= 150.0
