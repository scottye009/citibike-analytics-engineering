-- phase 4 of the project plan: snowflake warehouse setup
-- this file creates the core snowflake objects for the citibike project:
-- warehouse, database, schema, file format, stage, and raw landing table
-- this should be run before uploading parquet files or loading data

create or replace warehouse citibike_wh
  warehouse_size = 'xsmall'
  auto_suspend = 60
  auto_resume = true;

create or replace database citibike_db;
create or replace schema citibike_db.raw;

use warehouse citibike_wh;
use database citibike_db;
use schema raw;

create or replace file format parquet_format
  type = parquet;

create or replace stage citibike_raw_stage
  file_format = parquet_format;

create or replace table trips_raw (
    ride_id varchar,
    rideable_type varchar,
    started_at varchar,
    ended_at varchar,
    start_station_name varchar,
    start_station_id varchar,
    end_station_name varchar,
    end_station_id varchar,
    start_lat float,
    start_lng float,
    end_lat float,
    end_lng float,
    member_casual varchar,
    started_at_ts timestamp_ntz,
    ended_at_ts timestamp_ntz,
    trip_duration_minutes float,
    trip_date date,
    start_hour number,
    year number,
    month_num number,
    day_of_week varchar
);