WITH ranked AS (
    SELECT
        LOWER(TRIM(source))::text AS source,
        TRIM(location_slug)::text AS location_slug,
        forecast_issued_date::date AS forecast_issued_date,
        target_timestamp_utc::timestamptz AS target_timestamp_utc,
        lead_hours::smallint AS lead_hours,
        weather_code::smallint AS weather_code,
        temp::double precision AS temp,
        feelslike::double precision AS feelslike,
        humidity::double precision AS humidity,
        precip::double precision AS precip,
        precipprob::double precision AS precipprob,
        rain::double precision AS rain,
        windspeed::double precision AS windspeed,
        winddir::double precision AS winddir,
        cloudcover::double precision AS cloudcover,
        pressure::double precision AS pressure,
        NULLIF(TRIM(conditions), '')::text AS conditions,
        ingested_at::timestamptz AS ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY
                LOWER(TRIM(source)),
                TRIM(location_slug),
                forecast_issued_date,
                target_timestamp_utc
            ORDER BY ingested_at DESC
        ) AS row_num
    FROM {{ source('raw', 'weather_forecast_hourly') }}
    WHERE lead_hours IS NULL OR lead_hours >= 0
)

SELECT
    source,
    location_slug,
    forecast_issued_date,
    target_timestamp_utc,
    lead_hours,
    weather_code,
    temp,
    feelslike,
    humidity,
    precip,
    precipprob,
    rain,
    windspeed,
    winddir,
    cloudcover,
    pressure,
    conditions,
    ingested_at
FROM ranked
WHERE row_num = 1
