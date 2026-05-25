with start_stations as (

    select
        start_station_id as station_id,
        start_station_name as station_name,
        start_lat as latitude,
        start_lng as longitude
    from {{ ref('stg_trips') }}
    where start_station_id is not null
      and start_station_id != '-1'

),

end_stations as (

    select
        end_station_id as station_id,
        end_station_name as station_name,
        end_lat as latitude,
        end_lng as longitude
    from {{ ref('stg_trips') }}
    where end_station_id is not null
      and end_station_id != '-1'

),

unioned as (

    select * from start_stations
    union all
    select * from end_stations

),

ranked as (

    select
        station_id,
        station_name,
        latitude,
        longitude,
        row_number() over (
            partition by station_id
            order by station_name
        ) as rn
    from unioned
    where station_id is not null

)

select
    station_id,
    station_name,
    latitude,
    longitude
from ranked
where rn = 1