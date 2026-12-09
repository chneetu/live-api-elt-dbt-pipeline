{{
    config(
        materialized='incremental',
        unique_key=['location_id', 'observed_date'],
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

with hourly as (
    select * from {{ ref('stg_air_quality_hourly') }}
    {% if is_incremental() %}
        where observed_date >= (
            select max(observed_date) - interval '3 days' from {{ this }}
        )
    {% endif %}
),

daily_agg as (
    select
        md5(concat(location_id, '-', cast(observed_date as varchar))) as daily_air_quality_sk,
        location_id,
        observed_date,
        count(*) as hourly_observation_count,
        round(avg(pm2_5), 2) as avg_pm2_5,
        round(max(pm2_5), 2) as max_pm2_5,
        round(avg(pm10), 2) as avg_pm10,
        round(avg(european_aqi), 2) as avg_aqi,
        max(european_aqi) as max_aqi,
        (max(european_aqi) >= 60) as is_unhealthy_day,
        max(extracted_at_utc) as last_extracted_at_utc,
        current_timestamp as dbt_updated_at
    from hourly
    group by 1, 2, 3
)

select
    *,
    round(
        avg(avg_aqi) over (
            partition by location_id
            order by observed_date
            rows between 6 preceding and current row
        ),
        2
    ) as rolling_7d_avg_aqi
from daily_agg
