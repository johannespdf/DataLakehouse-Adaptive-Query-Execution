"""
DAG: Iceberg table maintenance (compaction, snapshot expiry, orphan cleanup).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "iceberg_table_maintenance",
    default_args=default_args,
    description="Run Iceberg table maintenance procedures",
    schedule_interval="0 2 * * 0",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["lakehouse", "iceberg", "maintenance"],
)

compact = BashOperator(
    task_id="compact_data_files",
    bash_command="""
    docker exec spark-iceberg spark-sql \\
        -e "CALL demo.system.rewrite_data_files(table => 'demo.lakehouse.yellow_taxi', options => map('target-file-size-bytes', '536870912'));"
    """,
    dag=dag,
)

expire = BashOperator(
    task_id="expire_snapshots",
    bash_command="""
    docker exec spark-iceberg spark-sql \\
        -e "CALL demo.system.expire_snapshots(table => 'demo.lakehouse.yellow_taxi', older_than => TIMESTAMP '2024-01-01 00:00:00', retain_last => 10);"
    """,
    dag=dag,
)

orphan_cleanup = BashOperator(
    task_id="delete_orphan_files",
    bash_command="""
    docker exec spark-iceberg spark-sql \\
        -e "CALL demo.system.delete_orphan_files(table => 'demo.lakehouse.yellow_taxi', older_than => TIMESTAMP '2024-01-01 00:00:00');"
    """,
    dag=dag,
)

compact >> expire >> orphan_cleanup
