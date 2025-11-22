from utils.spark_utils import get_spark
from pyspark.sql import functions as F

def silver_to_gold_item(spark):
    df_item = spark.read.format("iceberg").load("silver.dim_item")

    dim_item = df_item.filter(F.col("is_current") == True) \
        .select(F.col("item_key"),
                F.col("id"),
                F.col("name"),
                F.col("img_url"))

    dim_item.writeTo("gold.dim_item").createOrReplace()
    print("Table gold.dim_item is created/replace!")

if __name__ == "__main__":
    spark = get_spark()
    silver_to_gold_item(spark)
    spark.stop()