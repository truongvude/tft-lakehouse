import argparse
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
from spark_utils import match_info_schema, get_spark, create_branch, create_schema, create_or_merge_table

def main(spark, params):
    ingest_date = params.ingest_date
    rank = params.rank
    branch = params.branch
    schema = params.schema

    spark.sql("USE REFERENCE main IN nessie;")
    create_schema(spark, schema)
    create_schema(spark, "silver")
    create_schema(spark, "gold")
    create_branch(spark, "nessie", branch)
    spark.sql(f"USE REFERENCE {branch};")

    match_info = spark.read.schema(match_info_schema).parquet(f"s3a://lakehouse/bronze/ingest_date={ingest_date}/rank={rank}/match_info/")

    match_metadata_table = match_info.select("info.*", "metadata.*", "ingest_date", "rank") \
    .filter(F.col("queue_id") == 1100) \
    .select(F.col("match_id"),
            F.col("ingest_date"),
            F.col("rank"),
            F.to_date(F.from_unixtime(F.col("gameCreation") / 1000)).alias("game_creation"),
            F.round(F.col("game_length")).cast(IntegerType()).alias("game_length"),
            F.regexp_extract(F.col("game_version"), r"\d+\.\d+", 0).alias("game_version"),
            F.col("queue_id"),
            F.col("tft_set_number"))
    create_or_merge_table(spark, 
                          match_metadata_table, 
                          schema, 
                          "match_metadata", 
                          on_cols=["ingest_date", "match_id"], 
                          partition_cols=["ingest_date"])

    participant = match_info \
    .select(F.explode("info.participants").alias("participant"),
            F.col("metadata.match_id").alias("match_id"),
            F.col("ingest_date")) \
    .select("participant.*", "match_id", "ingest_date") \
    .withColumn("ingame", F.concat(F.col("riotIdGameName"), F.lit("#"), F.col("riotIdTagline")))

    participant_table = participant \
    .select(F.col("match_id"),
            F.col("ingest_date"),
            F.col("ingame"),
            F.col("level"),
            F.col("placement"),
            F.round(F.col("time_eliminated")).cast(IntegerType()).alias("time_eliminated"),
            F.col("total_damage_to_players"))
    create_or_merge_table(spark, 
                          participant_table, 
                          schema, 
                          "participant", 
                          on_cols=["ingest_date", "match_id", "ingame"], 
                          partition_cols=["ingest_date"])
    
    companion_table = participant \
    .select(F.col("match_id"),
            F.col("ingest_date"),
            F.col("ingame"),
            F.col("companion.*"))
    create_or_merge_table(spark, 
                          companion_table, 
                          schema, 
                          "companion", 
                          on_cols=["ingest_date", "match_id", "ingame"], 
                          partition_cols=["ingest_date"])

    trait_table = participant \
    .select(F.col("match_id"), 
            F.col("ingest_date"), 
            F.col("ingame"), 
            F.explode(F.col("traits")).alias("trait")) \
    .select(F.col("match_id"), 
            F.col("ingest_date"), 
            F.col("ingame"), 
            F.col("trait.*"))
    create_or_merge_table(spark, 
                          trait_table, 
                          schema, 
                          "trait", 
                          on_cols=["ingest_date", "match_id", "ingame", "name"], 
                          partition_cols=["ingest_date"])

    unit = participant \
    .select(F.col("ingame"), 
            F.col("match_id"), 
            F.col("ingest_date"), 
            F.explode(F.col("units")).alias("unit")) \
    .select(F.col("ingame"), 
            F.col("match_id"), 
            F.col("ingest_date"), 
            F.col("unit.*")) \
    .withColumn("name", 
                F.concat(F.upper(F.regexp_extract(F.col("character_id"), r"^[^_]+", 0)),
                         F.lit("_"),
                         F.initcap(F.regexp_extract(F.col("character_id"), r"_(.*)$", 1))))
    
    unit_table = unit.select(F.col("ingame"), 
                             F.col("match_id"), 
                             F.col("ingest_date"), 
                             F.col("name"), 
                             F.col("tier"))
    create_or_merge_table(spark, 
                          unit_table, 
                          schema, 
                          "unit", 
                          on_cols=["ingest_date", "match_id", "ingame", "name"], 
                          partition_cols=["ingest_date"])

    item_table = unit.select(F.col("ingame"), F.col("match_id"),
                             F.col("ingest_date"),
                             F.col("name").alias("champion_id"),
                             F.explode("itemNames").alias("name"))
    create_or_merge_table(spark, 
                          item_table, 
                          schema, 
                          "item", 
                          on_cols=["ingest_date", "match_id", "ingame", "champion_id", "name"], 
                          partition_cols=["ingest_date"]) 

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Spark job to execute silver phase")
    parser.add_argument("--ingest_date", help="Ingest date")
    parser.add_argument("--rank", required=True, help="Rank of dataset")
    parser.add_argument("--branch", required=True, help="Branch to write data to")
    parser.add_argument("--schema", required=True, help="Schema of table")

    args = parser.parse_args()
    spark = get_spark()

    spark.sparkContext.setLogLevel("ERROR")
    
    main(spark, args)
    spark.stop()