import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, date_format, input_file_name

def create_spark_session():
    return SparkSession.builder \
        .appName("field-study-ingestion") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.demo.type", "rest") \
        .config("spark.sql.catalog.demo.uri", "http://rest:8181") \
        .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
        .config("spark.sql.catalog.demo.warehouse", "s3://warehouse/wh/") \
        .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000") \
        .config("spark.sql.defaultCatalog", "demo") \
        .getOrCreate()

def main():
    spark = create_spark_session()

    csv_file = sys.argv[1] if len(sys.argv) > 1 else "/home/iceberg/data/FieldOfStudyData1415_1516_PP.csv"

    print(f"Reading CSV: {csv_file}")

    df = spark.read.option("header", "true").csv(csv_file)

    total = df.count()
    print(f"Rows: {total}, Columns: {len(df.columns)}")

    df.withColumn("ingested_at", current_timestamp()) \
      .withColumn("source_file", input_file_name()) \
      .writeTo("demo.lakehouse.field_of_study") \
      .using("iceberg") \
      .createOrReplace()

    spark.sql("SELECT COUNT(*) FROM demo.lakehouse.field_of_study").show()
    print("Ingestion complete")

    spark.stop()

if __name__ == "__main__":
    main()
