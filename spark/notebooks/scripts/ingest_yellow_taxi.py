"""
PySpark Data Ingestion Script with Adaptive Query Execution (AQE)

This script reads Parquet source data and ingests it into Iceberg tables.
AQE is enabled for optimized query execution plans at runtime.
"""
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, date_format

def create_spark_session(app_name="iceberg-ingestion"):
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.demo.type", "rest") \
        .config("spark.sql.catalog.demo.uri", "http://rest:8181") \
        .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
        .config("spark.sql.catalog.demo.warehouse", "s3://warehouse/wh/") \
        .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000") \
        .config("spark.sql.defaultCatalog", "demo") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "4") \
        .config("spark.sql.adaptive.join.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5.0") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB") \
        .config("spark.sql.adaptive.localShuffleReader.enabled", "true") \
        .config("spark.sql.adaptive.logLevel", "INFO") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.sql.autoBroadcastJoinThreshold", "10485760") \
        .getOrCreate()
    return spark

def create_database(spark, db_name="lakehouse"):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS demo.{db_name}")
    print(f"Database '{db_name}' created or already exists")

def ingest_yellow_taxi_data(spark, source_path, db_name="lakehouse"):
    print(f"Reading data from: {source_path}")

    df = spark.read.parquet(source_path)

    print(f"Source data shape: {df.count()} rows, {len(df.columns)} columns")

    df_with_metadata = df \
        .withColumn("ingested_at", current_timestamp()) \
        .withColumn("ingestion_date", date_format(current_timestamp(), "yyyy-MM-dd"))

    table_name = f"demo.{db_name}.yellow_taxi"

    df_with_metadata.writeTo(table_name).using("iceberg").createOrReplace()

    print(f"Data ingested into: {table_name}")
    return table_name

def show_aqe_metrics(spark):
    print("\n=== AQE Configuration ===")
    aqe_configs = [
        "spark.sql.adaptive.enabled",
        "spark.sql.adaptive.coalescePartitions.enabled",
        "spark.sql.adaptive.join.enabled",
        "spark.sql.adaptive.skewJoin.enabled",
        "spark.sql.adaptive.localShuffleReader.enabled",
    ]
    for config in aqe_configs:
        value = spark.conf.get(config, "unknown")
        print(f"  {config}: {value}")

if __name__ == "__main__":
    spark = create_spark_session("lakehouse-ingestion")
    show_aqe_metrics(spark)

    try:
        create_database(spark)

        if len(sys.argv) > 1:
            source_paths = sys.argv[1:]
        else:
            source_paths = [
                "/home/iceberg/data/yellow_tripdata_2021-04.parquet",
                "/home/iceberg/data/yellow_tripdata_2021-05.parquet",
                "/home/iceberg/data/yellow_tripdata_2021-06.parquet",
            ]

        for path in source_paths:
            print(f"\n--- Ingesting: {path} ---")
            ingest_yellow_taxi_data(spark, path)

        print("\n--- Final table count ---")
        spark.sql("SELECT COUNT(*) FROM demo.lakehouse.yellow_taxi").show()

        print("\nIngestion completed successfully!")
    except Exception as e:
        print(f"Error during ingestion: {e}")
        raise
    finally:
        spark.stop()
