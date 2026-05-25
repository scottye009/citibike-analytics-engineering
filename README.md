# NYC Citi Bike Analytics Engineering Platform

End-to-end analytics engineering project that turns monthly NYC Citi Bike trip files into tested Snowflake marts and Tableau dashboards.

This project was built to show a realistic data workflow across data engineering, analytics engineering, and BI: monthly ingestion, schema validation, PySpark standardization, incremental Snowflake loading, dbt modeling/tests/docs, Airflow orchestration, and dashboard reporting.

## Project Summary

- Processed **27 months / 96M+ Citi Bike trips** from monthly public trip files.
- Built a **9-task Airflow DAG** that runs the pipeline from monthly file download through dbt build.
- Modeled Snowflake data into **staging, fact, dimension, and reporting mart tables** with dbt.
- Created Tableau dashboards for **citywide usage**, **rider segmentation**, **station operations**, and **route behavior**.

## Architecture

![NYC Citi Bike Analytics Engineering Platform](assets/architecture.png)

## Airflow Orchestration

The full monthly pipeline is orchestrated with Airflow and can be triggered as a single DAG run.

![Airflow DAG Success](assets/airflow_dag_success.png)

## Tech Stack


| Layer           | Tools                                           |
| --------------- | ----------------------------------------------- |
| Ingestion       | Python, requests, ZIP extraction, manifest JSON |
| Processing      | PySpark, Parquet                                |
| Warehouse       | Snowflake                                       |
| Modeling        | dbt, SQL, YAML tests/docs                       |
| Orchestration   | Airflow, Astro, Docker                          |
| BI              | Tableau                                         |
| Version control | Git, GitHub                                     |

## Pipeline Workflow

The final Airflow DAG is designed as a one-click monthly workflow:

```text
check_project_files
→ download_month
→ ingest_tripdata
→ profile_schema
→ process_all_months
→ load_snowflake
→ dbt_debug
→ dbt_deps
→ dbt_build
```

The pipeline is rerunnable by design. Existing source files and processed months are skipped when possible, and the Snowflake loader only loads months that are not already present in the raw table.

## Data Modeling

The warehouse separates raw storage from analytics-ready modeling.


| Layer   | Object                         | Purpose                                             |
| ------- | ------------------------------ | --------------------------------------------------- |
| Raw     | `RAW.TRIPS_RAW`                | Loaded trip records before business modeling        |
| Staging | `ANALYTICS.STG_TRIPS`          | Cleaned source interface with standardized fields   |
| Core    | `ANALYTICS.FCT_TRIPS`          | Trip-level fact table                               |
| Core    | `ANALYTICS.DIM_DATES`          | Calendar dimension                                  |
| Core    | `ANALYTICS.DIM_STATIONS`       | Station dimension                                   |
| Mart    | `ANALYTICS.MART_CITY_DAILY`    | Daily usage, rider mix, bike type, duration metrics |
| Mart    | `ANALYTICS.MART_STATION_DAILY` | Station starts, ends, net flow, and activity        |
| Mart    | `ANALYTICS.MART_ROUTE_DAILY`   | Origin-destination route behavior                   |

Tableau connects to the dbt marts rather than the raw table, so core metric logic stays version-controlled in dbt instead of being hidden inside dashboard calculations.

## Data Quality Controls


| Area          | Check                                                                                    |
| ------------- | ---------------------------------------------------------------------------------------- |
| Source files  | Manifest records month, ZIP file, extracted CSVs, file size, hash, status, and timestamp |
| Schema        | Header comparison across monthly files to detect schema drift                            |
| Processing    | PySpark standardization outputs typed Parquet by month                                   |
| Warehouse     | Incremental loader checks which months are already present in Snowflake                  |
| dbt           | Tests for key fields, accepted values, relationships, and model integrity                |
| Documentation | dbt docs and lineage generated from model dependencies and YAML metadata                 |

## Tableau Dashboards

The Tableau workbook contains two final dashboards:

### 1. NYC Citi Bike Usage Overview

Shows citywide usage patterns from `MART_CITY_DAILY`:

- Total trips
- Average daily trips
- Average member share
- Average trip duration
- Daily trip trend
- Member vs casual trend
- Bike type mix over time

![NYC Citi Bike Usage Overview](assets/tableau_citywide_overview.png)

### 2. Station & Route Operations

Shows station and route behavior from `MART_STATION_DAILY` and `MART_ROUTE_DAILY`:

- Station activity map
- Top start stations
- Station net flow
- Top routes by trip volume
- Member vs casual mix on top routes
- Average duration among high-volume routes

![Station & Route Operations](assets/tableau_station_route_operations.png)

## Repository Structure

```text
DE-project/
├── citibike_airflow/
│   ├── dags/
│   ├── include/
│   ├── Dockerfile
│   └── requirements.txt
├── data/
│   └── manifests/
├── dbt/
│   └── citibike_dbt/
├── src/
│   ├── ingestion/
│   ├── processing/
│   └── warehouse/
├── tableau/
├── assets/
├── sql/
└── README.md
```

Large raw files, ZIPs, CSVs, Parquet outputs, logs, and credentials are intentionally excluded from GitHub.

## How to Run

### 1. Install dependencies

```bash
conda create -n analytics_env python=3.11
conda activate analytics_env
pip install -r requirements.txt
```

### 2. Configure Snowflake credentials

Create a local `.env` file from the example:

```bash
cp citibike_airflow/.env.example citibike_airflow/.env
```

Then fill in:

```text
SNOWFLAKE_ACCOUNT=
SNOWFLAKE_USER=
SNOWFLAKE_PASSWORD=
SNOWFLAKE_ROLE=
SNOWFLAKE_WAREHOUSE=
SNOWFLAKE_DATABASE=
```

Do not commit `.env`.

### 3. Run the Airflow pipeline

Start Docker Desktop, then run:

```bash
cd citibike_airflow
astro dev start
```

Open the Airflow UI and trigger:

```text
citibike_monthly_pipeline
```

### 4. Run dbt manually if needed

```bash
cd dbt/citibike_dbt
dbt deps
dbt build
dbt docs generate
```
