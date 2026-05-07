import sys
sys.path.append('/home/iceberg/notebooks/scripts')
from spark_utils import create_spark_session
from pyspark.sql.functions import col, sum, avg, count

def main():
    spark = create_spark_session("gold-aggregation")
    
    print("Gold: Aggregating from Silver layer")
    
    df = spark.read.table("demo.silver.field_of_study_clean")
    
    gold_df = df.groupBy("institution_name", "institution_type", "cip_family") \
        .agg(
            sum("completers").alias("total_completers"),
            count("*").alias("field_count"),
            avg("completers").alias("avg_completers")
        ) \
        .orderBy("institution_name", "cip_family")
    
    gold_df.writeTo("demo.gold.field_of_study_analytics") \
        .using("iceberg") \
        .createOrReplace()
    
    spark.sql("SELECT COUNT(*) FROM demo.gold.field_of_study_analytics").show()
    print("Gold aggregation complete")
    
    spark.stop()

if __name__ == "__main__":
    main()
