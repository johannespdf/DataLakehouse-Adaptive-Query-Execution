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
    "aqe_benchmark",
    default_args=default_args,
    description="AQE Benchmark: CSV, Parquet, Iceberg, Medallion Pipeline",
    schedule=None,
    start_date=datetime(2026, 5, 1),
    catchup=False,
    tags=["benchmark", "aqe", "spark", "iceberg"],
)

setup_data = BashOperator(
    task_id="setup_test_data",
    bash_command="docker exec spark-iceberg mkdir -p /opt/spark/results && docker exec spark-iceberg spark-sql -f /opt/spark/aqe-benchmark/01_setup_test_data.sql",
    dag=dag,
)

benchmark_csv = BashOperator(
    task_id="benchmark_csv",
    bash_command="docker exec spark-iceberg sh -c 'spark-sql -f /opt/spark/aqe-benchmark/02_benchmark_csv.sql 2>&1 | tee /opt/spark/results/csv_raw.txt; exit 0'",
    dag=dag,
)

benchmark_parquet = BashOperator(
    task_id="benchmark_parquet",
    bash_command="docker exec spark-iceberg sh -c 'spark-sql -f /opt/spark/aqe-benchmark/03_benchmark_parquet.sql 2>&1 | tee /opt/spark/results/parquet_raw.txt; exit 0'",
    dag=dag,
)

benchmark_iceberg = BashOperator(
    task_id="benchmark_iceberg",
    bash_command="docker exec spark-iceberg sh -c 'spark-sql -f /opt/spark/aqe-benchmark/04_benchmark_iceberg.sql 2>&1 | tee /opt/spark/results/iceberg_raw.txt; exit 0'",
    dag=dag,
)

benchmark_medallion = BashOperator(
    task_id="benchmark_medallion",
    bash_command="docker exec spark-iceberg sh -c 'spark-sql -f /opt/spark/aqe-benchmark/05_medallion_pipeline.sql 2>&1 | tee /opt/spark/results/medallion_raw.txt; exit 0'",
    dag=dag,
)

summary = BashOperator(
    task_id="show_summary",
    bash_command=(
        "echo '=== CSV Timings ===' && "
        "docker exec spark-iceberg grep 'Time taken:' /opt/spark/results/csv_raw.txt || true && "
        "echo '=== Parquet Timings ===' && "
        "docker exec spark-iceberg grep 'Time taken:' /opt/spark/results/parquet_raw.txt || true && "
        "echo '=== Iceberg Timings ===' && "
        "docker exec spark-iceberg grep 'Time taken:' /opt/spark/results/iceberg_raw.txt || true && "
        "echo '=== Medallion Timings ===' && "
        "docker exec spark-iceberg grep 'Time taken:' /opt/spark/results/medallion_raw.txt || true"
    ),
    dag=dag,
)

setup_data >> benchmark_csv >> benchmark_parquet >> benchmark_iceberg >> benchmark_medallion >> summary
