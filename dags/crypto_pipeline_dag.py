"""
DAG : crypto_pipeline_dag
Pipeline quotidien : Bronze → Silver → Gold → Snowflake
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["alerts@yourteam.com"],
}

with DAG(
    dag_id="crypto_pipeline_dag",
    default_args=default_args,
    schedule_interval="0 6 * * *",   # Tous les jours à 06h00
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["crypto"],
) as dag:

  ingest_bronze = BashOperator(
    task_id="ingest_bronze",
    bash_command="/home/airflow/.local/bin/python /opt/airflow/scripts/coingecko_to_bronze.py",
)

transform_silver = BashOperator(
    task_id='transform_silver',
    bash_command='/home/airflow/.local/bin/python /opt/airflow/scripts/transform_silver.py {{ ds }}',
)
build_gold = BashOperator(
    task_id="build_gold_model",
    bash_command="/home/airflow/.local/bin/python /opt/airflow/scripts/silver_to_gold.py",
)
load_snowflake = BashOperator(
    task_id="load_snowflake",
    bash_command="/home/airflow/.local/bin/python /opt/airflow/scripts/gold_to_snowflake.py",
)

    # Ordre d'exécution
ingest_bronze >> transform_silver >> build_gold >> load_snowflake