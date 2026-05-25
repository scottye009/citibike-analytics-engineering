select
    trip_id,
    bike_type,
    rider_type,
    started_at,
    ended_at,
    trip_date,
    start_hour,
    day_of_week,
    month_num,
    year,
    trip_duration_minutes,

    start_station_id,
    end_station_id,

    start_lat,
    start_lng,
    end_lat,
    end_lng

from {{ ref('stg_trips') }}