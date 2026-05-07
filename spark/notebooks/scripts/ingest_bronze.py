import sys
sys.path.append('/home/iceberg/notebooks/scripts')
from spark_utils import create_spark_session
from pyspark.sql.functions import current_timestamp, input_file_name

def main():
    spark = create_spark_session("bronze-ingestion")
    
    csv_file = sys.argv[1] if len(sys.argv) > 1 else "/home/iceberg/data/FieldOfStudyData1415_1516_PP.csv"
    
    print(f"Bronze: Reading CSV: {csv_file}")
    
    df = spark.read.option("header", "true").csv(csv_file)
    
    print(f"Bronze: Rows: {df.count()}, Columns: {len(df.columns)}")
    
    df.withColumn("ingested_at", current_timestamp()) \
      .withColumn("source_file", input_file_name()) \
      .writeTo("demo.bronze.field_of_study_raw") \
      .using("iceberg") \
      .createOrReplace()
    
    spark.sql("SELECT COUNT(*) FROM demo.bronze.field_of_study_raw").show()
    print("Bronze ingestion complete")
    
    spark.stop()

if __name__ == "__main__":
    main()
