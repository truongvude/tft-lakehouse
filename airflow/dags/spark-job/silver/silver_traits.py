import argparse
from pyspark.sql import functions as F
from utils.spark_utils import map_url, upsert_dim, get_spark
from utils.schema import dim_trait_schema

BUCKET_URL = "s3a://lakehouse"

def main(spark, params):
    schema = params.schema
    current_date = params.current_date
    df_traits = spark.read.schema(dim_trait_schema).parquet(f"{BUCKET_URL}/bronze/ingest_date={current_date}/dim_tfttraits/")

    df_traits_exploded = df_traits \
        .select(F.col("trait_id"),
                F.col("display_name"),
                F.explode(F.col("conditional_trait_sets")).alias("conditional_trait_set"),
                F.col("icon_path"),
                F.col("set")) \
        .select(F.col("trait_id"),
                F.col("display_name"),
                F.col("conditional_trait_set.*"),
                F.col("icon_path"),
                F.col("set"))
    
    df_traits_filtered = df_traits_exploded \
    .filter(~(F.col("trait_id").contains("Trait_")))

    df_traits_transformed = df_traits_filtered \
        .withColumn("trait_id", F.lower(F.col("trait_id"))) \
        .withColumn("style_name",
                        F.when(df_traits_filtered["style_name"] == "kUnique", "Độc Nhất")
                        .when(df_traits_filtered["style_name"] == "kBronze", "Đồng")
                        .when(df_traits_filtered["style_name"] == "kSilver", "Bạc")
                        .when(df_traits_filtered["style_name"] == "kGold", "Vàng")
                        .when(df_traits_filtered["style_name"] == "kChromatic", "Kim Cương")) \
        .withColumn("name", 
                        F.concat(F.col("min_units"),
                                F.lit(" "),
                                F.col("display_name"))) \
        .withColumn("img_url", map_url(F.col("icon_path"))) \
        .fillna(25000, subset=["max_units"])

    df_traits_table = df_traits_transformed \
        .select(F.col("trait_id").alias("id"),
                F.col("name"),
                F.col("display_name").alias("origin_name"),
                F.col("style_name"),
                F.col("set"),
                F.col("min_units"),
                F.col("max_units"),
                F.col("img_url"))
    
    df_traits_table = df_traits_table.drop_duplicates(subset=["id", "min_units"])

    upsert_dim(spark, 
               df_traits_table, 
               schema, 
               "trait", 
               ["id", "min_units"], 
               ["name", "origin_name", "style_name", "set", "max_units", "img_url"],
               current_date)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Script to ingest data to silver.traits table")
    parser.add_argument("--schema", 
                        help="Schema to write data to")
    parser.add_argument("--current_date", 
                        help="Date when start ingest (logical date)")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()