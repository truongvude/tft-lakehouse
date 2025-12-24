import argparse
from utils.spark_utils import get_spark
from pyspark.sql import functions as F
from utils.spark_utils import merge_table

def fact_units(spark, params):
    ingest_date = params.ingest_date

    df_unit = spark.read.format("iceberg").load("silver.player_units").filter(F.col("ingest_date")==f"{ingest_date}")
    dim_champion = spark.read.format("iceberg").load("silver.dim_champion")

    full_unit = df_unit.join(dim_champion, 
                             [df_unit.champion_id == dim_champion.id,
                             df_unit.ingest_date >= dim_champion.start_date,
                             df_unit.ingest_date <= dim_champion.end_date])
    
    fact_units = full_unit \
        .select(F.col("champion_key"),
                F.col("match_id"),
                F.col("player_ingame"),
                F.col("tier"),
                F.col("ingest_date"))
    
    merge_table(spark, 
                fact_units, 
                "gold", 
                "fact_units", 
                on_cols=["ingest_date", "match_id", "player_ingame", "champion_key", "tier"])


    print(f"Successfully merge table gold.fact_units on {ingest_date}!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", help="Logical date")
    args = parser.parse_args()
    spark = get_spark()
    fact_units(spark, args)
    spark.stop()