select distinct
    location_id,
    city,
    state,
    latitude,
    longitude
from {{ ref('stg_air_quality_hourly') }}
