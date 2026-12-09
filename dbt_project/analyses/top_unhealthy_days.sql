-- Ready-to-run analytical query: Top unhealthy air-quality days across Indian cities

select
    l.city,
    l.state,
    f.observed_date_ist,
    f.avg_aqi,
    f.max_aqi,
    f.rolling_7d_avg_aqi,
    f.dod_aqi_delta,
    f.city_aqi_rank
from {{ ref('fct_daily_city_air_quality') }} f
inner join {{ ref('dim_locations') }} l
    on f.location_id = l.location_id
where f.is_unhealthy_day = true
order by f.max_aqi desc, f.observed_date_ist desc
limit 20
