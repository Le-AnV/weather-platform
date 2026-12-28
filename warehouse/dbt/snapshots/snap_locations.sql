{% snapshot snap_locations %}

{{
    config(
        target_schema='snapshots',
        unique_key='location_slug',
        strategy='check',
        check_cols=[
            'name',
            'country',
            'country_code',
            'region',
            'climate_zone',
            'latitude',
            'longitude',
            'timezone',
            'tz_offset',
            'is_capital',
        ],
        invalidate_hard_deletes=True,
    )
}}

SELECT
    location_slug,
    name,
    country,
    country_code,
    region,
    climate_zone,
    latitude,
    longitude,
    timezone,
    tz_offset,
    is_capital,
    updated_at
FROM {{ ref('stg_locations') }}

{% endsnapshot %}
