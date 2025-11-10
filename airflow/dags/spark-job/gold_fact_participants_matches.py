import argparse
from utils.spark_utils import get_spark
from pyspark.sql import functions as F
from utils.spark_utils import merge_table

def fact_participant_matches(spark, params):
    ingest_date = params.ingest_date

    df_participant = spark.read.format("iceberg").load("silver.match_participants") \
        .filter(F.col("ingest_date")==f"{ingest_date}")
    merge_table(spark, 
                df_participant, 
                "gold", 
                "fact_participants_matches", 
                on_cols=["ingest_date", "match_id", "player_ingame"])

    print(f"Successfully merge table gold.fact_participants_matches on {ingest_date}!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest_date", help="Logical date")
    args = parser.parse_args()
    spark = get_spark()
    fact_participant_matches(spark, args)
    spark.stop()