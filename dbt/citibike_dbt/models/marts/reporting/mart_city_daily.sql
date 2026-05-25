with trips as (

    select *
    from {{ ref('fct_trips') }}

)

select
    trip_date as date_day,

    count(*) as total_trips,

    count_if(rider_type = 'member') as member_trips,
    count_if(rider_type = 'casual') as casual_trips,

    round(count_if(rider_type = 'member') / nullif(count(*), 0), 4) as member_trip_share,
    round(count_if(rider_type = 'casual') / nullif(count(*), 0), 4) as casual_trip_share,

    count_if(bike_type ilike '%electric%') as electric_bike_trips,
    count_if(bike_type not ilike '%electric%') as non_electric_bike_trips,

    round(avg(trip_duration_minutes), 2) as avg_trip_duration_minutes,
    round(median(trip_duration_minutes), 2) as median_trip_duration_minutes

from trips
group by 1