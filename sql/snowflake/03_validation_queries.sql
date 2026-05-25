-- phase 4: validation queries after loading one month into trips_raw

use warehouse citibike_wh;
use database citibike_db;
use schema raw;

select count(*) as row_count
from trips_raw;

select
  min(trip_date) as min_trip_date,
  max(trip_date) as max_trip_date,
  count(*) as row_count
from trips_raw;

select *
from trips_raw
limit 20;