# Phase 3 of the project plan: Processing and standardization
#
# What this script does:
# - reads one extracted monthly Citi Bike CSV
# - applies a consistent source schema
# - parses timestamps
# - adds a few technical fields used later downstream
# - removes clearly invalid rows
# - lightly standardizes a few null fields
# - writes the cleaned result as Parquet
#
# Why this matters:
# - creates a clean processed layer before warehouse loading
# - keeps raw ingestion separate from warehouse modeling
# - prepares the data for BigQuery and dbt
#
# Main output:
# - data/processed_parquet/<month>/

from pathlib import Path
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


RAW_UNZIPPED_DIR = Path("data/raw_unzipped")
PROCESSED_DIR = Path("data/processed_parquet")


def build_spark():
    spark = (
        SparkSession.builder
        .appName("citibike-standardize-tripdata")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    return spark


def get_source_schema():
    return StructType([
        StructField("ride_id", StringType(), True),
        StructField("rideable_type", StringType(), True),
        StructField("started_at", StringType(), True),
        StructField("ended_at", StringType(), True),
        StructField("start_station_name", StringType(), True),
        StructField("start_station_id", StringType(), True),
        StructField("end_station_name", StringType(), True),
        StructField("end_station_id", StringType(), True),
        StructField("start_lat", DoubleType(), True),
        StructField("start_lng", DoubleType(), True),
        StructField("end_lat", DoubleType(), True),
        StructField("end_lng", DoubleType(), True),
        StructField("member_casual", StringType(), True),
    ])


def find_month_csvs(month, raw_unzipped_dir):
    """Find all CSV files for a given month"""
    month_dir = raw_unzipped_dir / month

    if not month_dir.exists():
        raise SystemExit(f"Month folder not found: {month_dir}")

    csv_files = sorted(month_dir.glob("*.csv"))

    if not csv_files:
        raise SystemExit(f"No CSV files found in: {month_dir}")

    return csv_files


def standardize_nulls(df):
    # Keep this light. We only want a cleaner source-like processed layer.
    df = (
        df.withColumn(
            "start_station_name",
            F.when(F.col("start_station_name").isNull(), F.lit("Unknown"))
             .otherwise(F.col("start_station_name"))
        )
        .withColumn(
            "end_station_name",
            F.when(F.col("end_station_name").isNull(), F.lit("Unknown"))
             .otherwise(F.col("end_station_name"))
        )
        .withColumn(
            "start_station_id",
            F.when(F.col("start_station_id").isNull(), F.lit("-1"))
             .otherwise(F.col("start_station_id"))
        )
        .withColumn(
            "end_station_id",
            F.when(F.col("end_station_id").isNull(), F.lit("-1"))
             .otherwise(F.col("end_station_id"))
        )
        .withColumn(
            "end_lat",
            F.when(F.col("end_lat").isNull(), F.col("start_lat"))
             .otherwise(F.col("end_lat"))
        )
        .withColumn(
            "end_lng",
            F.when(F.col("end_lng").isNull(), F.col("start_lng"))
             .otherwise(F.col("end_lng"))
        )
    )

    return df


def main():
    parser = argparse.ArgumentParser(description="Standardize one month of Citi Bike trip data")
    parser.add_argument("--month", required=True, help="Month like 202401")
    parser.add_argument("--raw-unzipped-dir", default=str(RAW_UNZIPPED_DIR))
    parser.add_argument("--output-dir", default=str(PROCESSED_DIR))
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()

    month = args.month
    raw_unzipped_dir = Path(args.raw_unzipped_dir)
    output_dir = Path(args.output_dir) / month

    csv_paths = find_month_csvs(month, raw_unzipped_dir)
    print(f"Found {len(csv_paths)} CSV files for month {month}")
    for csv_path in csv_paths:
        print(f"  - {csv_path.name}")

    spark = build_spark()

    try:
        # Read all CSV files for this month using an explicit schema
        df = (
            spark.read
            .option("header", True)
            .schema(get_source_schema())
            .csv([str(p) for p in csv_paths])  # Read multiple CSV files at once
        )

        raw_count = df.count()
        print(f"Raw row count: {raw_count:,}")
        print(f"Raw columns: {df.columns}")

        # Parse timestamps and add technical fields for downstream warehouse use
        # Note: timestamps include milliseconds (e.g., 2024-01-06 13:09:36.807)
        df = (
            df.withColumn("started_at_ts", F.to_timestamp("started_at", "yyyy-MM-dd HH:mm:ss.SSS"))
              .withColumn("ended_at_ts", F.to_timestamp("ended_at", "yyyy-MM-dd HH:mm:ss.SSS"))
              .withColumn(
                  "trip_duration_minutes",
                  (F.col("ended_at_ts").cast("long") - F.col("started_at_ts").cast("long")) / 60.0
              )
              .withColumn("trip_date", F.to_date("started_at_ts"))
              .withColumn("start_hour", F.hour("started_at_ts"))
              .withColumn("year", F.year("started_at_ts"))
              .withColumn("month_num", F.month("started_at_ts"))
              .withColumn("day_of_week", F.date_format("started_at_ts", "E"))
        )

        # Remove clearly invalid source rows
        df = (
            df.filter(F.col("ride_id").isNotNull())
              .filter(F.col("started_at_ts").isNotNull())
              .filter(F.col("ended_at_ts").isNotNull())
              .filter(F.col("trip_duration_minutes") > 0)
        )

        # Light null handling only
        df = standardize_nulls(df)

        cleaned_count = df.count()
        print(f"Cleaned row count: {cleaned_count}")
        print(f"Rows removed: {raw_count - cleaned_count}")

        if output_dir.exists() and not args.overwrite:
            raise SystemExit(
                f"Output already exists: {output_dir}\n"
                f"Use --overwrite if you want to replace it."
            )

        write_mode = "overwrite" if args.overwrite else "errorifexists"

        (
            df.write
            .mode(write_mode)
            .parquet(str(output_dir))
        )

        print(f"Processed Parquet written to: {output_dir}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()