from pathlib import Path
import argparse
import os
import sys

import snowflake.connector


# Default project paths are relative to the project root.
# When Airflow runs this, it will cd into PROJECT_DIR first.
PROCESSED_DIR = Path("data/processed_parquet")


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Missing required environment variable: {name}")
    return value


def connect_snowflake():
    return snowflake.connector.connect(
        account=require_env("SNOWFLAKE_ACCOUNT"),
        user=require_env("SNOWFLAKE_USER"),
        password=require_env("SNOWFLAKE_PASSWORD"),
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "CITIBIKE_DB"),
        schema=os.environ.get("SNOWFLAKE_RAW_SCHEMA", "RAW"),
    )


def run_query(cur, sql: str, params=None):
    print(f"\nSQL> {sql}")
    cur.execute(sql, params or ())
    return cur


def get_local_months(processed_dir: Path) -> list[str]:
    if not processed_dir.exists():
        raise SystemExit(f"Processed directory not found: {processed_dir}")

    months = []
    for path in processed_dir.iterdir():
        if path.is_dir() and path.name.isdigit() and len(path.name) == 6:
            parquet_files = list(path.rglob("*.parquet"))
            if parquet_files:
                months.append(path.name)

    return sorted(months)


def table_exists(cur, database: str, schema: str, table: str) -> bool:
    sql = f"""
        select count(*)
        from {database}.information_schema.tables
        where table_schema = %s
          and table_name = %s
    """
    cur.execute(sql, (schema.upper(), table.upper()))
    return cur.fetchone()[0] > 0


def get_loaded_months(cur, database: str, schema: str, table: str) -> set[str]:
    """
    Checks which trip months are already present in Snowflake.

    RAW.TRIPS_RAW may store started_at as a string, so we use
    TRY_TO_TIMESTAMP_NTZ before formatting to YYYYMM.
    """
    sql = f"""
        select distinct
            to_char(try_to_timestamp_ntz(started_at), 'YYYYMM') as month
        from {database}.{schema}.{table}
        where try_to_timestamp_ntz(started_at) is not null
        order by 1
    """
    cur.execute(sql)
    return {row[0] for row in cur.fetchall()}


def upload_month_to_stage(cur, processed_dir: Path, month: str, stage_name: str):
    month_dir = processed_dir / month
    parquet_files = sorted(month_dir.rglob("*.parquet"))

    if not parquet_files:
        raise RuntimeError(f"No parquet files found for month {month}: {month_dir}")

    # Remove existing staged files for that month so reruns are clean.
    run_query(cur, f"remove @{stage_name}/{month}")

    print(f"\nUploading {len(parquet_files)} parquet files for {month}...")

    for parquet_file in parquet_files:
        file_uri = f"file://{parquet_file.resolve()}"
        put_sql = (
            f"put {file_uri} "
            f"@{stage_name}/{month} "
            f"auto_compress=false "
            f"overwrite=true"
        )
        run_query(cur, put_sql)


def copy_month_into_table(
    cur,
    database: str,
    schema: str,
    table: str,
    month: str,
    stage_name: str,
):
    """
    Loads staged parquet into the raw table.

    MATCH_BY_COLUMN_NAME lets Snowflake map Parquet columns to table columns
    by name instead of relying on column position.
    """
    copy_sql = f"""
        copy into {database}.{schema}.{table}
        from @{stage_name}/{month}
        file_format = (type = parquet)
        match_by_column_name = case_insensitive
        on_error = abort_statement
    """
    run_query(cur, copy_sql)


def count_rows_for_month(cur, database: str, schema: str, table: str, month: str) -> int:
    sql = f"""
        select count(*)
        from {database}.{schema}.{table}
        where to_char(try_to_timestamp_ntz(started_at), 'YYYYMM') = %s
    """
    cur.execute(sql, (month,))
    return cur.fetchone()[0]

def main():
    parser = argparse.ArgumentParser(
        description="Load processed Citi Bike parquet files into Snowflake RAW.TRIPS_RAW."
    )
    parser.add_argument("--processed-dir", default=str(PROCESSED_DIR))
    parser.add_argument("--month", help="Optional single month to load, like 202604")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--force", action="store_true", help="Reload even if month already exists")
    args = parser.parse_args()

    processed_dir = Path(args.processed_dir)

    database = os.environ.get("SNOWFLAKE_DATABASE", "CITIBIKE_DB")
    schema = os.environ.get("SNOWFLAKE_RAW_SCHEMA", "RAW")
    table = os.environ.get("SNOWFLAKE_RAW_TABLE", "TRIPS_RAW")
    stage = os.environ.get("SNOWFLAKE_STAGE", "CITIBIKE_PARQUET_STAGE")

    local_months = get_local_months(processed_dir)

    if args.month:
        if args.month not in local_months:
            raise SystemExit(
                f"Requested month {args.month} not found in {processed_dir}. "
                f"Available months: {local_months}"
            )
        local_months = [args.month]

    print(f"Processed parquet directory: {processed_dir.resolve()}")
    print(f"Local processed months: {local_months}")

    conn = connect_snowflake()

    try:
        cur = conn.cursor()

        run_query(cur, f"use database {database}")
        run_query(cur, f"use schema {schema}")
        run_query(cur, f"use warehouse {os.environ.get('SNOWFLAKE_WAREHOUSE', 'COMPUTE_WH')}")

        if not table_exists(cur, database, schema, table):
            raise SystemExit(
                f"Target table does not exist: {database}.{schema}.{table}\n"
                f"Create/load it once first, or add table creation logic later."
            )

        loaded_months = get_loaded_months(cur, database, schema, table)
        print(f"Months already loaded in Snowflake: {sorted(loaded_months)}")

        if args.force:
            months_to_load = local_months
        else:
            months_to_load = [m for m in local_months if m not in loaded_months]

        print(f"Months selected for loading: {months_to_load}")

        if not months_to_load:
            print("\nNo missing months to load. Snowflake is already up to date.")
            return

        if args.dry_run:
            print("\nDry run only. No files uploaded and no rows copied.")
            return

        run_query(cur, f"create stage if not exists {schema}.{stage}")

        for month in months_to_load:
            print(f"\n==============================")
            print(f"Loading month: {month}")
            print(f"==============================")

            upload_month_to_stage(
                cur=cur,
                processed_dir=processed_dir,
                month=month,
                stage_name=f"{schema}.{stage}",
            )

            copy_month_into_table(
                cur=cur,
                database=database,
                schema=schema,
                table=table,
                month=month,
                stage_name=f"{schema}.{stage}",
            )

            month_count = count_rows_for_month(cur, database, schema, table, month)
            print(f"Snowflake row count for {month}: {month_count}")

        print("\nSnowflake load complete.")

    finally:
        conn.close()


if __name__ == "__main__":
    main()