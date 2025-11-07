import argparse
from pyspark.sql import functions as F
from pyspark.sql.types import LongType
from utils.spark_utils import get_spark, merge_table
from utils.schema import match_info_schema

def main(spark, params):
    ingest_date = params.ingest_date
    rank = params.rank
    schema = params.schema


    match_info = spark.read.schema(match_info_schema).parquet(f"s3a://lakehouse/bronze/ingest_date={ingest_date}/rank={rank}/match_info/")

    match_metadata_table = match_info \
        .select("info.*", "metadata.*", "ingest_date", "rank") \
                .filter(F.col("queue_id") == 1100) \
                        .withColumn("region", F.regexp_extract(F.col("match_id"), r"[A-Z0-9]+", 0)) \
                                        .select(F.col("match_id"),
                                                F.col("ingest_date"),
                                                F.col("rank"),
                                                F.to_date(
                                                F.from_unixtime(
                                                        F.col("gameCreation") / 1000)).alias("game_creation"),
                                                F.round(F.col("game_length")).cast(LongType()).alias("game_length"),
                                                F.concat(
                                                F.regexp_extract(F.col("game_version"), r"\d+\.\d+", 0), 
                                                                        F.lit(".1")).alias("game_version"),
                                                F.col("queue_id"),
                                                F.col("tft_set_number"),
                                                F.col("region"))
    merge_table(spark, 
                match_metadata_table, 
                schema, 
                "match_metadata", 
                on_cols=["ingest_date", "match_id"])

    participant = match_info \
        .select(F.explode("info.participants").alias("participant"),
                F.col("metadata.match_id").alias("match_id"),
                F.col("ingest_date")) \
                        .select("participant.*", "match_id", "ingest_date") \
                                .withColumn("player_ingame", F.concat(F.col("riotIdGameName"), F.lit("#"), F.col("riotIdTagline")))

    match_participants_table = participant \
        .select(F.col("match_id"),
                F.col("ingest_date"),
                F.col("player_ingame"),
                F.col("level"),
                F.col("placement"),
                F.round(F.col("time_eliminated")).cast(LongType()).alias("time_eliminated"),
                F.col("total_damage_to_players"))
    merge_table(spark, 
                match_participants_table, 
                schema, 
                "match_participants", 
                on_cols=["ingest_date", "match_id", "player_ingame"])

    player_companion_table = participant \
        .select(F.col("companion.item_ID").alias("companion_id"),
                F.col("match_id"),
                F.col("ingest_date"),
                F.col("player_ingame"),
                F.col("companion.skin_ID").alias("skin_id"),
                F.col("companion.species").alias("species"))
    merge_table(spark, 
                player_companion_table, 
                schema, 
                "player_companion", 
                on_cols=["ingest_date", "match_id", "player_ingame"])

    trait_table_explode = participant \
        .select(F.col("match_id"), 
                F.col("ingest_date"), 
                F.col("player_ingame"), 
                F.explode(F.col("traits")).alias("trait"))
    
    player_traits_table = trait_table_explode \
        .select(F.col("match_id"), 
                F.col("ingest_date"), 
                F.col("player_ingame"), 
                F.col("trait.name").alias("trait_id"),
                F.col("trait.num_units").alias("num_units"),
                F.col("trait.style").alias("style"),
                F.col("trait.tier_current").alias("tier_current"),
                F.col("trait.tier_total").alias("tier_total"))
    merge_table(spark, 
                player_traits_table, 
                schema, 
                "player_traits", 
                on_cols=["ingest_date", "match_id", "player_ingame", "trait_id"])

    unit = participant \
        .select(F.col("player_ingame"), 
                F.col("match_id"), 
                F.col("ingest_date"), 
                F.explode(F.col("units")).alias("unit")) \
                        .select(F.col("player_ingame"), 
                                F.col("match_id"), 
                                F.col("ingest_date"), 
                                F.col("unit.*")) \
                                        .withColumn("name", 
                                                    F.concat(
                                                        F.upper(F.regexp_extract(F.col("character_id"), r"^[^_]+", 0)),
                                                        F.lit("_"),
                                                        F.initcap(F.regexp_extract(F.col("character_id"), r"_(.*)$", 1))))
    
    player_units_table = unit \
        .select(F.col("player_ingame"), 
                F.col("match_id"), 
                F.col("ingest_date"), 
                F.col("name").alias("champion_id"), 
                F.col("tier"))
    merge_table(spark, 
                player_units_table, 
                schema, 
                "player_units", 
                on_cols=["ingest_date", "match_id", "player_ingame", "champion_id"])

    unit_item_table = unit \
        .select(F.col("player_ingame"), 
                F.col("match_id"),
                F.col("ingest_date"),
                F.col("name").alias("champion_id"),
                F.explode("itemNames").alias("name"))
    merge_table(spark, 
                unit_item_table, 
                schema, 
                "unit_items", 
                on_cols=["ingest_date", "match_id", "player_ingame", "champion_id", "name"])

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Spark job to execute silver phase")
    parser.add_argument("--ingest_date", help="Ingest date")
    parser.add_argument("--rank", required=True, help="Rank of dataset")
    parser.add_argument("--schema", required=True, help="Schema of table")

    args = parser.parse_args()
    spark = get_spark()

    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()