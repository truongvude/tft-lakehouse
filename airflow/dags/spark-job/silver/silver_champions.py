import argparse
from pyspark.sql import functions as F
from utils.spark_utils import map_url, upsert_dim, get_spark
from utils.schema import dim_champion_schema

BUCKET_URL = "s3a://lakehouse"

def main(spark, params):
    schema = params.schema
    current_date = params.current_date
    df_champions = spark.read.schema(dim_champion_schema).parquet(f"{BUCKET_URL}/bronze/ingest_date={current_date}/dim_tftchampions/")


    df_champions_record = df_champions \
        .select("character_record.*")
    
    df_champions_filtered = df_champions_record \
        .filter((F.col("rarity") != 0) & (F.size(F.col("traits")) > 0))
    
    df_champions_exploded = df_champions_filtered \
        .select(F.col("*"), F.explode(F.col("traits")).alias("trait")) \
        .select(F.col("*"), F.col("trait.*"))
    
    df_champions_transformed = df_champions_exploded \
        .groupby("character_id", "display_name", "rarity", "squareIconPath") \
        .agg(F.collect_list("id").alias("traits")) \
        .withColumn("character_id", F.lower(F.col("character_id"))) \
        .withColumn("traits", F.array_sort(F.col("traits"))) \
        .withColumn("img_url", map_url(F.col("squareIconPath")))
    
    df_champions_table = df_champions_transformed \
        .select(F.col("character_id").alias("id"),
                F.col("display_name").alias("name"),
                F.col("rarity"),
                F.col("traits"),
                F.col("img_url"))

    upsert_dim(spark, 
               df_champions_table, 
               schema, 
               "champion", 
               ["id"], 
               ["name", "rarity", "traits", "img_url"], 
               current_date)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Script to ingest data to silver.champions table")
    parser.add_argument("--schema", 
                        help="Schema to write data to")
    parser.add_argument("--current_date", 
                        help="Date when start ingest (logical date)")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()