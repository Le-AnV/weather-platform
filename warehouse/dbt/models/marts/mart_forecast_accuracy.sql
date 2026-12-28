SELECT
    location_slug::text AS location_slug,
    resolved_city::text AS resolved_city,
    region::text AS region,
    climate_zone::text AS climate_zone,
    forecast_issued_date::date AS forecast_issued_date,
    lead_day_bucket::text AS lead_day_bucket,
    COUNT(*)::integer AS sample_hours,
    AVG(abs_temp_error)::double precision AS temp_mae,
    SQRT(AVG(sq_temp_error))::double precision AS temp_rmse,
    AVG(temp_error)::double precision AS temp_bias,
    AVG(abs_humidity_error)::double precision AS humidity_mae,
    AVG(abs_precip_error)::double precision AS precip_mae
FROM {{ ref('int_forecast_accuracy') }}
GROUP BY
    location_slug,
    resolved_city,
    region,
    climate_zone,
    forecast_issued_date,
    lead_day_bucket
