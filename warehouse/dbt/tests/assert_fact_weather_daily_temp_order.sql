-- Ensure daily temperature ordering holds: tempmin <= temp <= tempmax (within 0.01 C tolerance).
SELECT
    location_id,
    date_id,
    tempmin,
    temp,
    tempmax
FROM {{ ref('fact_weather_daily') }}
WHERE (tempmin IS NOT NULL AND temp IS NOT NULL AND tempmin > temp + 0.01)
   OR (temp IS NOT NULL AND tempmax IS NOT NULL AND temp > tempmax + 0.01)
   OR (tempmin IS NOT NULL AND tempmax IS NOT NULL AND tempmin > tempmax + 0.01)
