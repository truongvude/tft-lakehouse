import argparse
from utils.spark_utils import get_spark
from pyspark.sql import functions as F
from utils.spark_utils import merge_table

def fact_companions_players(spark, params):
    ingest_date = params.ingest_date

    df_companion = spark.read.format("iceberg").load("silver.player_companion").filter(F.col("ingest_date")==f"{ingest_date}")
    dim_companion = spark.read.format("iceberg").load("silver.dim_companion")

    full_companion = df_companion \
        .join(dim_companion, 
              [df_companion.companion_id == dim_companion.id,
              df_companion.ingest_date >= dim_companion.start_date,
              df_companion.ingest_date <= dim_companion.end_date])
    
    fact_companion = full_companion \
        .select(F.col("companion_key"),
                F.col("match_id"),
                F.col("player_ingame"),
                F.col("ingest_date"))
    
    merge_table(spark, 
                fact_companion, 
                "gold", 
                "fact_companions_players", 
                on_cols=["ingest_date", "match_id", "player_ingame"])

    print(f"Successfully merge table gold.fact_companions_players on {ingest_date}!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", help="Logical date")
    args = parser.parse_args()
    spark = get_spark()
    fact_companions_players(spark, args)
    spark.stop()