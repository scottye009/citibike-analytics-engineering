from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

# This is the copied non-dbt project folder inside Airflow.
# On your Mac:
#   citibike_airflow/include/project/citibike_source
# Inside the Airflow Docker container:
#   /usr/local/airflow/include/project/citibike_source
PROJECT_DIR = "/usr/local/airflow/include/project/citibike_source"
TARGET_MONTH = "202603"

# This is your dbt project copied into Airflow.
DBT_PROJECT_DIR = "/usr/local/airflow/include/dbt/citibike_dbt"
DBT_PROFILES_DIR = "/usr/local/airflow/include/dbt"

with DAG(
    dag_id="citibike_monthly_pipeline",
    description="Run Citi Bike ingestion, schema profiling, PySpark processing, and dbt warehouse build.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["citibike", "airflow", "dbt", "snowflake"],
) as dag:

    check_project_files = BashOperator(
        task_id="check_project_files",
        bash_command=(
            "echo 'Checking copied Citi Bike project files...' && "
            f"ls -lah {PROJECT_DIR} && "
            f"test -f {PROJECT_DIR}/src/ingestion/download_month.py && "
            f"test -f {PROJECT_DIR}/src/warehouse/load_snowflake.py && "
            f"test -f {PROJECT_DIR}/src/ingestion/ingest_tripdata.py && "
            f"test -f {PROJECT_DIR}/src/ingestion/profile_schema.py && "
            f"test -f {PROJECT_DIR}/src/processing/process_all_months.py && "
            f"test -d {PROJECT_DIR}/data && "
            f"test -d {DBT_PROJECT_DIR}/models && "
            f"test -f {DBT_PROJECT_DIR}/dbt_project.yml && "
            "echo 'All required project files found.'"
        ),
    )

    download_month = BashOperator(
        task_id="download_month",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python src/ingestion/download_month.py --month {TARGET_MONTH}"
        ),
    )

    ingest_tripdata = BashOperator(
        task_id="ingest_tripdata",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/ingestion/ingest_tripdata.py"
        ),
    )

    profile_schema = BashOperator(
        task_id="profile_schema",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/ingestion/profile_schema.py"
        ),
    )

    process_all_months = BashOperator(
        task_id="process_all_months",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/processing/process_all_months.py"
        ),
    )
    
    load_snowflake = BashOperator(
        task_id="load_snowflake",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/warehouse/load_snowflake.py"
        ),
    )

    dbt_debug = BashOperator(
        task_id="dbt_debug",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt debug --profiles-dir {DBT_PROFILES_DIR}"
        ),
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt deps --profiles-dir {DBT_PROFILES_DIR}"
        ),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt build --profiles-dir {DBT_PROFILES_DIR}"
        ),
    )

    (
        check_project_files
        >> download_month
        >> ingest_tripdata
        >> profile_schema
        >> process_all_months
        >> load_snowflake
        >> dbt_debug
        >> dbt_deps
        >> dbt_build
    )