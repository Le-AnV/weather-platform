-- Ensure marts.fact_weather_daily has strictly unique (location_id, date_id) grain.
SELECT
    location_id,
    date_id,
    COUNT(*) AS row_count
FROM {{ ref('fact_weather_daily') }}
GROUP BY location_id, date_id
HAVING COUNT(*) > 1
