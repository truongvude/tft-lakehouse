import argparse
from pyspark.sql import functions as F
from pyspark.sql.types import DateType
from utils.spark_utils import get_spark
import os

def main(spark, params):
    string_assets = params.string_assets
    ingest_date = params.ingest_date
    input_path = params.input_path
    list_assets = string_assets.split(",")
    
    BUCKET_URL = "s3a://lakehouse"

    for name in list_assets:
        full_path = os.path.join(input_path, f"{name}.json")
        df = spark.read.json(full_path, multiLine=True)
        df = df.withColumn("ingest_date", F.lit(ingest_date).cast(DateType()))
        df.coalesce(1).write.mode("overwrite").parquet(f"{BUCKET_URL}/bronze/ingest_date={ingest_date}/dim_{name}/")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Spark job to execute bronze phase")
    parser.add_argument("--string_assets", required=True, help="Json contain assets name")
    parser.add_argument("--ingest_date", required=True, help="Ingest date")
    parser.add_argument("--input_path", required=True, help="Path of raw dataset")

    args = parser.parse_args()
    spark = get_spark()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()
