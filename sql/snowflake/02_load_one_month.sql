-- phase 4: validate one-month warehouse load
-- assumes 202401 parquet files have already been uploaded to @citibike_raw_stage

use warehouse citibike_wh;
use database citibike_db;
use schema raw;

list @citibike_raw_stage;

copy into trips_raw
from @citibike_raw_stage
match_by_column_name = case_insensitive
file_format = (format_name = parquet_format)
on_error = abort_statement;