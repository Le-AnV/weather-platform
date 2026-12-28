SELECT
    TRIM(location_slug)::text AS location_slug,
    TRIM(name)::text AS name,
    TRIM(country)::text AS country,
    UPPER(TRIM(country_code))::text AS country_code,
    TRIM(region)::text AS region,
    TRIM(climate_zone)::text AS climate_zone,
    latitude::double precision AS latitude,
    longitude::double precision AS longitude,
    TRIM(timezone)::text AS timezone,
    tz_offset::double precision AS tz_offset,
    is_capital::boolean AS is_capital,
    updated_at::timestamptz AS updated_at
FROM {{ source('raw', 'locations') }}
