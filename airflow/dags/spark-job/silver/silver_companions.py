import argparse
from pyspark.sql import functions as F
from utils.spark_utils import map_url, upsert_dim, get_spark
from utils.schema import dim_companion_schema

BUCKET_URL = "s3a://lakehouse"

def main(spark, params):
    schema = params.schema
    current_date = params.current_date
    df_companions = spark.read.schema(dim_companion_schema).parquet(f"{BUCKET_URL}/bronze/ingest_date={current_date}/dim_companions/")

    df_companions_transformed = df_companions \
        .drop_duplicates(subset=["itemId"]) \
        .withColumn("TFTRarity",
                    F.when(df_companions["TFTRarity"] == "kStandard", "Thường")
                    .when(df_companions["TFTRarity"] == "kLegendary", "Sử Thi")
                    .when(df_companions["TFTRarity"] == "kMythic", "Huyền Thoại")
                    .when(df_companions["TFTRarity"] == "kGold", "Hàng Hiệu")) \
        .withColumn("img_url", map_url(F.col("loadoutsIcon")))

    df_companions_table = df_companions_transformed \
        .select(F.col("itemId").alias("id"),
                F.col("name"),
                F.col("level"),
                F.col("TFTRarity").alias("rarity"),
                F.col("img_url"))

    upsert_dim(spark, 
               df_companions_table, 
               schema, 
               "companion", 
               ["id"], 
               ["name", "level", "rarity", "img_url"], 
               current_date)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Script to ingest data to silver.companions table")
    parser.add_argument("--schema", 
                        help="Schema to write data to")
    parser.add_argument("--current_date", 
                        help="Date when start ingest (logical date)")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()