import argparse
from utils.spark_utils import get_spark
from pyspark.sql import functions as F
from utils.spark_utils import merge_table

def fact_traits_players(spark, params):
    ingest_date = params.ingest_date

    df_trait = spark.read.format("iceberg").load("silver.player_traits").filter(F.col("ingest_date")==f"{ingest_date}")
    dim_trait = spark.read.format("iceberg").load("silver.dim_trait")

    full_trait = df_trait.join(dim_trait, 
                               [df_trait.trait_id == dim_trait.id, 
                                df_trait.num_units >= dim_trait.min_units,
                                df_trait.num_units <= dim_trait.max_units,
                                df_trait.ingest_date >= dim_trait.start_date,
                                df_trait.ingest_date <= dim_trait.end_date])
    
    fact_trait = full_trait \
        .select(F.col("trait_key"),
                F.col("match_id"),
                F.col("player_ingame"),
                F.col("num_units"),
                F.col("ingest_date"))


    merge_table(spark, 
                fact_trait, 
                "gold", 
                "fact_traits_players", 
                on_cols=["ingest_date", "match_id", "player_ingame", "trait_key"])

    print(f"Successfully merge table gold.fact_traits_players on {ingest_date}!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", help="Logical date")
    args = parser.parse_args()
    spark = get_spark()
    fact_traits_players(spark, args)
    spark.stop()