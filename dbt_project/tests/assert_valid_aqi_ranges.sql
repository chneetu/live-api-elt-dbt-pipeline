-- Custom singular test: fails if any daily AQI or PM2.5 value is outside realistic bounds.

select
    location_id,
    observed_date,
    avg_aqi,
    max_aqi,
    avg_pm2_5
from {{ ref('fct_daily_city_air_quality') }}
where avg_aqi < 0
   or max_aqi > 1000
   or avg_pm2_5 < 0
