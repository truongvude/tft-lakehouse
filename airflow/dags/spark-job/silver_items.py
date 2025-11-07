import argparse
from pyspark.sql import functions as F
from utils.spark_utils import map_url, upsert_dim, get_spark
from utils.schema import dim_item_schema

def main(spark, params):
    current_date = params.current_date
    schema = params.schema
    df_items = spark.read.schema(dim_item_schema).parquet(f"s3a://lakehouse/bronze/ingest_date={current_date}/dim_tftitems/")

    df_items_filtered = df_items \
        .filter((F.col("nameId").contains("_Item")) & (~F.col("nameId").contains("_Item_Debug")))

    df_items_transformed = df_items_filtered \
        .withColumn("img_url", map_url(F.col("squareIconPath"))) \
        .drop_duplicates(subset=["nameId"])

    df_items_table = df_items_transformed \
        .select(F.col("nameId").alias("id"),
                F.col("name"),
                F.col("img_url"))
    
    upsert_dim(spark, 
               df_items_table, 
               schema, 
               "item", 
               ["id"], 
               ["name", "img_url"], 
               current_date)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Script to ingest data to silver.items table")
    parser.add_argument("--schema", 
                        help="Schema to write data to")
    parser.add_argument("--current_date", 
                        help="Date when start ingest (logical date)")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()