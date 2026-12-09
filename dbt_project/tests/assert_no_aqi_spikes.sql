-- Anomaly / spike detection test:
-- Fails if any daily avg_aqi jumps > 3x above its 7-day rolling average.

select
    location_id,
    observed_date,
    avg_aqi,
    rolling_7d_avg_aqi
from {{ ref('fct_daily_city_air_quality') }}
where rolling_7d_avg_aqi > 0
  and avg_aqi > (3.0 * rolling_7d_avg_aqi)
