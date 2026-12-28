SELECT
    ROW_NUMBER() OVER (ORDER BY location_slug)::integer AS location_id,
    location_slug::text AS location_slug,
    (name || ', ' || country)::text AS address,
    name::text AS resolved_city,
    country::text AS resolved_country,
    region::text AS region,
    climate_zone::text AS climate_zone,
    latitude::double precision AS latitude,
    longitude::double precision AS longitude,
    timezone::text AS timezone,
    tz_offset::double precision AS tzoffset,
    is_capital::boolean AS is_capital,
    dbt_valid_from::timestamptz AS valid_from,
    dbt_valid_to::timestamptz AS valid_to,
    (dbt_valid_to IS NULL)::boolean AS is_current,
    updated_at::timestamptz AS updated_at
FROM {{ ref('snap_locations') }}
WHERE dbt_valid_to IS NULL
