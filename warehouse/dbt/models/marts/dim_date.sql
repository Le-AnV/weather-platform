WITH spine AS (
    SELECT GENERATE_SERIES('2023-01-01'::date, '2028-12-31'::date, '1 day'::interval)::date AS full_date
),

observed_dates AS (
    SELECT DISTINCT obs_date::date AS full_date FROM {{ ref('stg_weather_daily') }}
    UNION
    SELECT DISTINCT obs_date::date AS full_date FROM {{ ref('stg_weather_hourly') }}
    UNION
    SELECT DISTINCT obs_date::date AS full_date FROM {{ ref('stg_air_quality_hourly') }}
),

all_dates AS (
    SELECT full_date FROM spine
    UNION
    SELECT full_date FROM observed_dates
)

SELECT
    TO_CHAR(full_date, 'YYYYMMDD')::integer AS date_id,
    full_date,
    EXTRACT(YEAR FROM full_date)::smallint AS year,
    EXTRACT(MONTH FROM full_date)::smallint AS month,
    EXTRACT(DAY FROM full_date)::smallint AS day,
    EXTRACT(QUARTER FROM full_date)::smallint AS quarter,
    EXTRACT(ISODOW FROM full_date)::smallint AS day_of_week,
    TRIM(TO_CHAR(full_date, 'Day'))::text AS day_name,
    (EXTRACT(ISODOW FROM full_date) IN (6, 7))::boolean AS is_weekend,
    CASE
        WHEN EXTRACT(MONTH FROM full_date) BETWEEN 5 AND 10 THEN 'rainy'
        ELSE 'dry'
    END::text AS season_vn
FROM all_dates
ORDER BY full_date
