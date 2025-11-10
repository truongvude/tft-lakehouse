def create_branch(spark, catalog, name):
    spark.sql(f"CREATE BRANCH IF NOT EXISTS {name} IN {catalog} FROM main;")
    return f"Sucessfully created branch {name} in {catalog}"

def create_schema(spark, schema_name):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name};")

def create_champion(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.dim_champion (
        champion_key STRING,
        id STRING,
        name STRING,
        rarity BIGINT,
        traits ARRAY<STRING>,
        img_url STRING,
        start_date DATE,
        end_date DATE,
        is_current BOOLEAN,
        hash_value STRING
        );
        """)
    print(f"Created table silver.dim_champion")
    
    
def create_companion(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.dim_companion (
        companion_key STRING,
        id STRING,
        name STRING,
        level BIGINT,
        rarity STRING,
        img_url STRING,
        start_date DATE,
        end_date DATE,
        is_current BOOLEAN,
        hash_value STRING
        );
        """)
    print(f"Created table silver.dim_companion")

def create_trait(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.dim_trait (
        trait_key STRING,
        id STRING,
        name STRING,
        origin_name STRING,
        style_name STRING,
        set STRING,
        min_units BIGINT,
        max_units BIGINT,
        img_url STRING,
        start_date DATE,
        end_date DATE,
        is_current BOOLEAN,
        hash_value STRING
        );
        """)
    print(f"Created table silver.dim_trait")

def create_item(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.dim_item (
        item_key STRING,
        id STRING,
        name STRING,
        img_url STRING,
        start_date DATE,
        end_date DATE,
        is_current BOOLEAN,
        hash_value STRING
        );
        """)
    print(f"Created table silver.dim_item")

def create_silver_unit_items(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.unit_items (
        match_id STRING,
        ingest_date DATE,
        player_ingame STRING,
        champion_id STRING,
        item_id STRING
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table silver.unit_items")


def create_silver_player_units(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.player_units (
        match_id STRING,
        ingest_date DATE,
        player_ingame STRING,
        champion_id STRING,
        tier BIGINT
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table silver.player_units")

def create_silver_match_metadata(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.match_metadata (
        match_id STRING,
        rank STRING,
        ingest_date DATE,
        game_creation DATE,
        game_length BIGINT,
        game_version STRING,
        queue_id BIGINT,
        tft_set_number BIGINT,
        region STRING
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table silver.match_metadata")


def create_silver_player_traits(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.player_traits (
        match_id STRING,
        ingest_date DATE,
        player_ingame STRING,
        trait_id STRING,
        num_units BIGINT,
        style BIGINT,
        tier_current BIGINT,
        tier_total BIGINT
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table silver.player_traits")

def create_silver_match_participants(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.match_participants (
        match_id STRING,
        ingest_date DATE,
        player_ingame STRING,
        level BIGINT,
        placement BIGINT,
        time_eliminated BIGINT,
        total_damage_to_players BIGINT
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table silver.match_participants")


def create_silver_player_companion(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.player_companion (
        companion_id BIGINT,
        match_id STRING,
        ingest_date DATE,
        player_ingame STRING,
        skin_id BIGINT,
        species STRING
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table silver.player_companion")


def create_gold_fact_participants_matches(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.fact_participants_matches (
        match_id STRING,
        player_ingame STRING,
        level BIGINT,
        placement BIGINT,
        time_eliminated BIGINT,
        total_damage_to_players BIGINT,
        ingest_date DATE
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table gold.fact_participants_matches")

def create_gold_fact_companions_players(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.fact_companions_players (
        companion_key STRING,
        match_id STRING,
        player_ingame STRING,
        ingest_date DATE
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table gold.fact_companions_players")


def create_gold_fact_traits_players(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.fact_traits_players (
        trait_key STRING,
        match_id STRING,
        player_ingame STRING,
        num_units BIGINT,
        ingest_date DATE
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table gold.fact_traits_players")


def create_gold_fact_units(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.fact_units (
        champion_key STRING,
        match_id STRING,
        player_ingame STRING,
        tier BIGINT,
        ingest_date DATE
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table gold.fact_units")


def create_gold_fact_units_items(spark):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold.fact_units_items (
        item_key STRING,
        match_id STRING,
        player_ingame STRING,
        champion_key STRING,
        ingest_date DATE
        )
        USING ICEBERG
        PARTITIONED BY (ingest_date);
        """)
    print(f"Created table gold.fact_units_items")