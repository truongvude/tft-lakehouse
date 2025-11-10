from utils.spark_utils import get_spark
from pyspark.sql import functions as F

def silver_to_gold_trait(spark):
    df_match_metadata = spark.read.format("iceberg").load("silver.match_metadata")

    dim_match = df_match_metadata \
        .select(F.col("match_id"),
                F.col("rank"),
                F.col("game_creation"),
                F.col("game_length"),
                F.col("game_version"),
                F.col("queue_id"),
                F.col("tft_set_number"),
                F.col("region"))

    dim_match \
        .writeTo("gold.dim_match") \
        .createOrReplace()

if __name__ == "__main__":
    spark = get_spark()
    silver_to_gold_trait(spark)
    spark.stop()