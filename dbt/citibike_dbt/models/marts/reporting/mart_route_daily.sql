with trips as (

    select *
    from {{ ref('fct_trips') }}
    where start_station_id is not null
      and end_station_id is not null
      and start_station_id != '-1'
      and end_station_id != '-1'

),

routes as (

    select
        trip_date as date_day,
        start_station_id,
        end_station_id,

        count(*) as trip_count,
        round(avg(trip_duration_minutes), 2) as avg_trip_duration_minutes,
        round(median(trip_duration_minutes), 2) as median_trip_duration_minutes,

        count_if(rider_type = 'member') as member_trips,
        count_if(rider_type = 'casual') as casual_trips

    from trips
    group by 1, 2, 3

)

select
    routes.date_day,

    routes.start_station_id,
    start_stations.station_name as start_station_name,
    start_stations.latitude as start_latitude,
    start_stations.longitude as start_longitude,

    routes.end_station_id,
    end_stations.station_name as end_station_name,
    end_stations.latitude as end_latitude,
    end_stations.longitude as end_longitude,

    routes.trip_count,
    routes.avg_trip_duration_minutes,
    routes.median_trip_duration_minutes,
    routes.member_trips,
    routes.casual_trips

from routes
left join {{ ref('dim_stations') }} as start_stations
    on routes.start_station_id = start_stations.station_id
left join {{ ref('dim_stations') }} as end_stations
    on routes.end_station_id = end_stations.station_id