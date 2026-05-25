with source as (

    select *
    from {{ source('citibike_raw', 'trips_raw') }}

),

renamed as (

    select
        ride_id as trip_id,
        rideable_type as bike_type,
        member_casual as rider_type,
        started_at_ts as started_at,
        ended_at_ts as ended_at,
        trip_date,
        start_hour,
        day_of_week,
        month_num,
        year,
        trip_duration_minutes,
        start_station_name,
        start_station_id,
        end_station_name,
        end_station_id,
        start_lat,
        start_lng,
        end_lat,
        end_lng
    from source

)

select *
from renamed