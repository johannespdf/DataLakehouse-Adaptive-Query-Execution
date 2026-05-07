from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

dag = DAG(
    "lakehouse_ingestion_medallion",
    default_args=default_args,
    description="Medallion: Bronze → Silver(AQE) → Gold",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["medallion", "iceberg", "spark", "aqe"],
)

check_spark = BashOperator(
    task_id="check_spark",
    bash_command="docker exec spark-iceberg spark-submit --version",
    dag=dag,
)

bronze = BashOperator(
    task_id="bronze_ingest",
    bash_command="docker exec spark-iceberg spark-submit /home/iceberg/notebooks/scripts/ingest_bronze.py /home/iceberg/data/FieldOfStudyData1415_1516_PP.csv",
    dag=dag,
)

silver = BashOperator(
    task_id="silver_process_aqe",
    bash_command="docker exec spark-iceberg spark-submit /home/iceberg/notebooks/scripts/process_silver.py",
    dag=dag,
)

gold = BashOperator(
    task_id="gold_aggregate",
    bash_command="docker exec spark-iceberg spark-submit /home/iceberg/notebooks/scripts/aggregate_gold.py",
    dag=dag,
)

verify = BashOperator(
    task_id="verify_medallion",
    bash_command="docker exec spark-iceberg spark-sql -e 'SHOW DATABASES;'",
    dag=dag,
)

check_spark >> bronze >> silver >> gold >> verify
