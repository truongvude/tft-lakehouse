import argparse
from utils.spark_utils import get_spark
from pyspark.sql import functions as F
from utils.spark_utils import merge_table

def fact_units_items(spark, params):
    ingest_date = params.ingest_date

    df_units_item = spark.read.format("iceberg").load("silver.unit_items").filter(F.col("ingest_date")==f"{ingest_date}")
    dim_item = spark.read.format("iceberg").load("silver.dim_item")
    dim_champion = spark.read.format("iceberg").load("silver.dim_champion")

    full_unit_item = df_units_item \
        .join(dim_item,
            [df_units_item.item_id == dim_item.id,
            df_units_item.ingest_date >= dim_item.start_date,
            df_units_item.ingest_date <= dim_item.end_date]) \
        .join(dim_champion,
            [df_units_item.champion_id == dim_champion.id,
            df_units_item.ingest_date >= dim_champion.start_date,
            df_units_item.ingest_date <= dim_champion.end_date])
    
    fact_unit_item = full_unit_item \
        .select(F.col("item_key"),
                F.col("match_id"),
                F.col("player_ingame"),
                F.col("champion_key"),
                F.col("ingest_date"))
    
    merge_table(spark, 
                fact_unit_item, 
                "gold", 
                "fact_units_items", 
                on_cols=["ingest_date", "match_id", "player_ingame", "champion_key", "item_key"])


    print(f"Successfully merge table gold.fact_units_items on {ingest_date}!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", help="Logical date")
    args = parser.parse_args()
    spark = get_spark()
    fact_units_items(spark, args)
    spark.stop()