from utils.spark_utils import get_spark
from pyspark.sql import functions as F

def silver_to_gold_champion(spark):
    df_companion = spark.read.format("iceberg").load("silver.dim_companion")

    dim_companion = df_companion.filter(F.col("is_current") == True) \
        .select(F.col("companion_key"),
                F.col("id"),
                F.col("name"),
                F.col("level"),
                F.col("rarity"),
                F.col("img_url"))

    dim_companion.writeTo("gold.dim_companion").createOrReplace()
    print("Table gold.dim_companion is created/replace!")

if __name__ == "__main__":
    spark = get_spark()
    silver_to_gold_champion(spark)
    spark.stop()