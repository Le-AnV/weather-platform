-- Ensure marts.fact_weather_hourly has strictly unique (location_id, date_id, time_id) grain.
SELECT
    location_id,
    date_id,
    time_id,
    COUNT(*) AS row_count
FROM {{ ref('fact_weather_hourly') }}
GROUP BY location_id, date_id, time_id
HAVING COUNT(*) > 1
