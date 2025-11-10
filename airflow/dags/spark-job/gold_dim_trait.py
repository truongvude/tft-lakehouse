from utils.spark_utils import get_spark
from pyspark.sql import functions as F

def silver_to_gold_trait(spark):
    df_trait = spark.read.format("iceberg").load("silver.dim_trait")

    dim_trait = df_trait.filter(F.col("is_current") == True) \
        .select(F.col("trait_key"),
                F.col("id"),
                F.col("name"),
                F.col("origin_name"),
                F.col("style_name"),
                F.col("set"),
                F.col("min_units"),
                F.col("max_units"),
                F.col("img_url"))

    dim_trait.writeTo("gold.dim_trait").createOrReplace()
    print("Table gold.dim_trait is created/replace!")

if __name__ == "__main__":
    spark = get_spark()
    silver_to_gold_trait(spark)
    spark.stop()