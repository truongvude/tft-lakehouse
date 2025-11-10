from utils.spark_utils import get_spark
from pyspark.sql import functions as F

def silver_to_gold_champion(spark):
    df_champion = spark.read.format("iceberg").load("silver.dim_champion")

    dim_champion = df_champion.filter(F.col("is_current") == True) \
        .select(F.col("champion_key"),
                F.col("id"),
                F.col("name"),
                F.col("rarity"),
                F.col("traits"),
                F.col("img_url"))

    dim_champion.writeTo("gold.dim_champion").createOrReplace()
    print("Table gold.dim_champion is created/replace!")

if __name__ == "__main__":
    spark = get_spark()
    silver_to_gold_champion(spark)
    spark.stop()