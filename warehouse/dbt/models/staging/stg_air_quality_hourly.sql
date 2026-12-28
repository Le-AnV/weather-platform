WITH ranked AS (
    SELECT
        LOWER(TRIM(aq.source))::text AS source,
        TRIM(aq.location_slug)::text AS location_slug,
        aq.obs_timestamp_utc::timestamptz AS obs_timestamp_utc,
        aq.obs_date::date AS obs_date,
        TO_CHAR(aq.obs_date, 'YYYYMMDD')::integer AS date_id,
        COALESCE(
            aq.obs_hour,
            EXTRACT(
                HOUR FROM (aq.obs_timestamp_utc AT TIME ZONE COALESCE(loc.timezone, 'UTC'))
            )::smallint
        )::smallint AS obs_hour,
        aq.pm2_5::double precision AS pm2_5,
        aq.pm10::double precision AS pm10,
        aq.carbon_monoxide::double precision AS carbon_monoxide,
        aq.nitrogen_dioxide::double precision AS nitrogen_dioxide,
        aq.sulphur_dioxide::double precision AS sulphur_dioxide,
        aq.ozone::double precision AS ozone,
        aq.uv_index::double precision AS uv_index,
        aq.us_aqi::double precision AS us_aqi,
        aq.european_aqi::double precision AS european_aqi,
        aq.ingested_at::timestamptz AS ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY LOWER(TRIM(aq.source)), TRIM(aq.location_slug), aq.obs_timestamp_utc
            ORDER BY aq.ingested_at DESC
        ) AS row_num
    FROM {{ source('raw', 'air_quality_hourly') }} AS aq
    LEFT JOIN {{ ref('stg_locations') }} AS loc
        ON loc.location_slug = TRIM(aq.location_slug)
)

SELECT
    source,
    location_slug,
    obs_timestamp_utc,
    obs_date,
    date_id,
    obs_hour,
    pm2_5,
    pm10,
    carbon_monoxide,
    nitrogen_dioxide,
    sulphur_dioxide,
    ozone,
    uv_index,
    us_aqi,
    european_aqi,
    ingested_at
FROM ranked
WHERE row_num = 1
