-- Ensure forecast accuracy metrics are non-negative and RMSE >= MAE (within float tolerance).
SELECT
    location_slug,
    forecast_issued_date,
    lead_day_bucket,
    temp_mae,
    temp_rmse,
    humidity_mae,
    precip_mae
FROM {{ ref('mart_forecast_accuracy') }}
WHERE (temp_mae IS NOT NULL AND temp_mae < 0)
   OR (temp_rmse IS NOT NULL AND temp_rmse < 0)
   OR (temp_mae IS NOT NULL AND temp_rmse IS NOT NULL AND temp_rmse < temp_mae - 0.000001)
   OR (humidity_mae IS NOT NULL AND humidity_mae < 0)
   OR (precip_mae IS NOT NULL AND precip_mae < 0)
