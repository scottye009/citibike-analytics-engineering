with starts as (

    select
        trip_date as date_day,
        start_station_id as station_id,
        count(*) as trips_started,
        round(avg(trip_duration_minutes), 2) as avg_started_trip_duration_minutes
    from {{ ref('fct_trips') }}
    where start_station_id is not null
      and start_station_id != '-1'
    group by 1, 2

),

ends as (

    select
        trip_date as date_day,
        end_station_id as station_id,
        count(*) as trips_ended,
        round(avg(trip_duration_minutes), 2) as avg_ended_trip_duration_minutes
    from {{ ref('fct_trips') }}
    where end_station_id is not null
      and end_station_id != '-1'
    group by 1, 2

),

combined as (

    select
        coalesce(starts.date_day, ends.date_day) as date_day,
        coalesce(starts.station_id, ends.station_id) as station_id,
        coalesce(starts.trips_started, 0) as trips_started,
        coalesce(ends.trips_ended, 0) as trips_ended,
        starts.avg_started_trip_duration_minutes,
        ends.avg_ended_trip_duration_minutes
    from starts
    full outer join ends
        on starts.date_day = ends.date_day
       and starts.station_id = ends.station_id

),

final as (

    select
        combined.date_day,
        combined.station_id,
        stations.station_name,
        stations.latitude,
        stations.longitude,

        combined.trips_started,
        combined.trips_ended,
        combined.trips_ended - combined.trips_started as net_flow,

        combined.avg_started_trip_duration_minutes,
        combined.avg_ended_trip_duration_minutes

    from combined
    left join {{ ref('dim_stations') }} as stations
        on combined.station_id = stations.station_id

)

select *
from final