WITH base AS (
    SELECT
        loc.location_slug,
        loc.resolved_city,
        loc.resolved_country,
        loc.region,
        loc.climate_zone,
        d.date_id,
        d.full_date AS obs_date,
        d.year,
        d.month,
        d.is_weekend,
        d.season_vn,
        f.temp,
        f.tempmax,
        f.tempmin,
        f.humidity,
        f.precip,
        f.windspeed,
        f.windgust,
        f.uvindex,
        f.avg_pm2_5,
        f.max_us_aqi,
        f.heat_index_max,
        f.conditions
    FROM {{ ref('fact_weather_daily') }} AS f
    INNER JOIN {{ ref('dim_location') }} AS loc
        ON loc.location_id = f.location_id
    INNER JOIN {{ ref('dim_date') }} AS d
        ON d.date_id = f.date_id
),

enriched AS (
    SELECT
        *,
        AVG(temp) OVER (
            PARTITION BY location_slug
            ORDER BY obs_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS rolling_7d_temp_avg,
        AVG(avg_pm2_5) OVER (
            PARTITION BY location_slug
            ORDER BY obs_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS rolling_7d_pm2_5_avg,
        AVG(temp) OVER (
            PARTITION BY location_slug, month
        ) AS monthly_temp_avg
    FROM base
)

SELECT
    location_slug::text AS location_slug,
    resolved_city::text AS resolved_city,
    resolved_country::text AS resolved_country,
    region::text AS region,
    climate_zone::text AS climate_zone,
    date_id::integer AS date_id,
    obs_date::date AS obs_date,
    year::smallint AS year,
    month::smallint AS month,
    is_weekend::boolean AS is_weekend,
    season_vn::text AS season_vn,
    temp::double precision AS temp,
    tempmax::double precision AS tempmax,
    tempmin::double precision AS tempmin,
    humidity::double precision AS humidity,
    precip::double precision AS precip,
    windspeed::double precision AS windspeed,
    windgust::double precision AS windgust,
    uvindex::double precision AS uvindex,
    avg_pm2_5::double precision AS avg_pm2_5,
    max_us_aqi::double precision AS max_us_aqi,
    heat_index_max::double precision AS heat_index_max,
    rolling_7d_temp_avg::double precision AS rolling_7d_temp_avg,
    rolling_7d_pm2_5_avg::double precision AS rolling_7d_pm2_5_avg,
    (temp - monthly_temp_avg)::double precision AS temp_vs_monthly_avg_c,
    COALESCE(tempmax >= 37.0, FALSE)::boolean AS is_heatwave,
    COALESCE(precip >= 50.0, FALSE)::boolean AS is_heavy_rain,
    CASE
        WHEN max_us_aqi IS NULL THEN 'Unknown'
        WHEN max_us_aqi <= 50 THEN 'Good'
        WHEN max_us_aqi <= 100 THEN 'Moderate'
        WHEN max_us_aqi <= 150 THEN 'Unhealthy for Sensitive Groups'
        WHEN max_us_aqi <= 200 THEN 'Unhealthy'
        WHEN max_us_aqi <= 300 THEN 'Very Unhealthy'
        ELSE 'Hazardous'
    END::text AS aqi_advisory_level,
    conditions::text AS conditions
FROM enriched
