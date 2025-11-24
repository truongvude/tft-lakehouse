from utils.spark_utils import get_spark
from utils.ddl import *

def init_lakehouse(spark):
    spark.sql("USE REFERENCE main in nessie")
    create_schema(spark, "silver")
    create_schema(spark, "gold")
    create_branch(spark, "nessie", "staging")

    spark.sql("USE REFERENCE staging in nessie")
    create_companion(spark)
    create_champion(spark)
    create_item(spark)
    create_trait(spark)
    
    create_silver_match_metadata(spark)
    create_silver_match_participants(spark)
    create_silver_player_companion(spark)
    create_silver_player_traits(spark)
    create_silver_player_units(spark)
    create_silver_unit_items(spark)

    create_gold_fact_participants_matches(spark)
    create_gold_fact_traits_players(spark)
    create_gold_fact_companions_players(spark)
    create_gold_fact_units_items(spark)
    create_gold_fact_units(spark)

if __name__ == "__main__":
    spark = get_spark()
    init_lakehouse(spark)
    spark.stop()