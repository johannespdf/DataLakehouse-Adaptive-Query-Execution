import sys
sys.path.append('/home/iceberg/notebooks/scripts')
from spark_utils import create_spark_session
from pyspark.sql.functions import col, upper, trim, when

def main():
    spark = create_spark_session("silver-processing-aqe", enable_aqe=True)
    
    print("Silver: Reading from Bronze layer")
    
    df = spark.read.table("demo.bronze.field_of_study_raw")
    
    print(f"Silver: Input rows: {df.count()}")
    
    silver_df = df.select(
        col("UNITID").alias("institution_id"),
        col("INSTNM").alias("institution_name"),
        trim(col("CIPDESC")).alias("field_of_study"),
        col("DEBT_ALL_PP_ANY_N").alias("completers"),
        col("CIPCODE").alias("cip_code"),
        col("CONTROL").alias("institution_type"),
        col("CIPCODE").alias("cip_family"),
        col("ingested_at"),
        col("source_file")
    ).withColumn("field_of_study", upper(col("field_of_study"))) \
     .withColumn("completers", when(col("completers").isNull(), 0).otherwise(col("completers").cast("integer"))) \
     .filter(col("institution_name").isNotNull())
    
    silver_df.writeTo("demo.silver.field_of_study_clean") \
        .using("iceberg") \
        .createOrReplace()
    
    spark.sql("SELECT COUNT(*) FROM demo.silver.field_of_study_clean").show()
    print("Silver processing complete with AQE")
    
    spark.stop()

if __name__ == "__main__":
    main()
