import argparse
from pyspark.sql import functions as F
from pyspark.sql.types import DateType
from utils.spark_utils import get_spark
from utils.schema import raw_schema

def main(spark, params):
    ingest_date = params.ingest_date
    rank = params.rank
    input_path = params.input_path

    BUCKET_URL = "s3a://lakehouse"

    df = spark.read.schema(raw_schema).json(input_path, multiLine=True)
    df = df.withColumn("ingest_date", F.lit(ingest_date).cast(DateType())) \
        .withColumn("rank", F.lit(rank))

    df.coalesce(1).write.mode("overwrite").parquet(f"{BUCKET_URL}/bronze/ingest_date={ingest_date}/rank={rank}/match_info/")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Spark job to execute bronze phase")
    parser.add_argument("--ingest_date", required=True, help="Ingest date")
    parser.add_argument("--rank", required=True, help="Rank of dataset")
    parser.add_argument("--input_path", required=True, help="Path of raw dataset")

    args = parser.parse_args()
    spark = get_spark()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()
