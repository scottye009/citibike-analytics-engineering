with dates as (

    select distinct
        trip_date
    from {{ ref('stg_trips') }}
    where trip_date is not null

)

select
    trip_date as date_day,
    extract(year from trip_date) as year,
    extract(month from trip_date) as month_num,
    extract(day from trip_date) as day_num,
    dayname(trip_date) as day_name,
    case
        when dayofweek(trip_date) in (0, 6) then true
        else false
    end as is_weekend
from dates