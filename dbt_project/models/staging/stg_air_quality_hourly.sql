with source as (
    select * from {{ source('raw', 'air_quality_hourly') }}
),

deduplicated as (
    select
        md5(concat(cast(location_id as varchar), '-', cast(observed_at_utc as varchar))) as observation_sk,
        cast(location_id as varchar) as location_id,
        trim(cast(city as varchar)) as city,
        trim(cast(state as varchar)) as state,
        cast(latitude as double) as latitude,
        cast(longitude as double) as longitude,
        cast(observed_at_utc as timestamptz) as observed_at_utc,
        cast(cast(observed_at_utc as timestamptz) as date) as observed_date,
        cast(pm10 as double) as pm10,
        cast(pm2_5 as double) as pm2_5,
        cast(carbon_monoxide as double) as carbon_monoxide,
        cast(nitrogen_dioxide as double) as nitrogen_dioxide,
        cast(ozone as double) as ozone,
        cast(european_aqi as integer) as european_aqi,
        cast(extracted_at_utc as timestamptz) as extracted_at_utc,
        cast(batch_date as date) as batch_date,
        row_number() over (
            partition by location_id, observed_at_utc
            order by cast(extracted_at_utc as timestamptz) desc
        ) as row_num
    from source
)

select
    observation_sk,
    location_id,
    city,
    state,
    latitude,
    longitude,
    observed_at_utc,
    observed_date,
    pm10,
    pm2_5,
    carbon_monoxide,
    nitrogen_dioxide,
    ozone,
    european_aqi,
    extracted_at_utc,
    batch_date
from deduplicated
where row_num = 1
