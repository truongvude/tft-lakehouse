import os
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as F

match_info_schema = StructType([
    StructField('info', StructType([
        StructField('gameCreation', LongType(), True), 
        StructField('game_length', DoubleType(), True), 
        StructField('game_version', StringType(), True), 
        StructField('participants', ArrayType(StructType([
            StructField('companion', StructType([
                StructField('content_ID', StringType(), True), 
                StructField('item_ID', LongType(), True), 
                StructField('skin_ID', LongType(), True), 
                StructField('species', StringType(), True)]), True), 
            StructField('level', LongType(), True), 
            StructField('placement', LongType(), True), 
            StructField('riotIdGameName', StringType(), True), 
            StructField('riotIdTagline', StringType(), True), 
            StructField('time_eliminated', DoubleType(), True), 
            StructField('total_damage_to_players', LongType(), True), 
            StructField('traits', ArrayType(StructType([
                StructField('name', StringType(), True), 
                StructField('num_units', LongType(), True), 
                StructField('style', LongType(), True), 
                StructField('tier_current', LongType(), True), 
                StructField('tier_total', LongType(), True)]), True), True), 
            StructField('units', ArrayType(StructType([
                StructField('character_id', StringType(), True), 
                StructField('itemNames', ArrayType(StringType(), True), True), 
                StructField('tier', LongType(), True)]), True), True), 
            StructField('win', BooleanType(), True)]), True), True), 
        StructField('queue_id', LongType(), True), 
        StructField('tft_set_number', LongType(), True)]), True), 
    StructField('metadata', StructType([
        StructField('match_id', StringType(), True)]), True), 
    StructField('ingest_date', DateType(), True), 
    StructField('rank', StringType(), True)])

def get_spark():
    spark = SparkSession.builder \
        .config("spark.driver.bindAddress", os.getenv("SPARK_DRIVER_BIND_ADDRESS")) \
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST")) \
        .config("spark.sql.extensions", os.getenv("SPARK_SQL_EXTENSIONS")) \
        .config("spark.sql.catalog.nessie", os.getenv("SPARK_SQL_CATALOG")) \
        .config("spark.sql.catalog.nessie.type", os.getenv("SPARK_SQL_CATALOG_TYPE")) \
        .config("spark.sql.defaultCatalog", os.getenv("SPARK_SQL_DEFAULT_CATALOG")) \
        .config("spark.sql.catalog.nessie.uri", os.getenv("SPARK_SQL_CATALOG_URI")) \
        .config("spark.sql.catalog.nessie.ref", os.getenv("SPARK_SQL_CATALOG_REF")) \
        .config("spark.sql.catalog.nessie.warehouse", os.getenv("SPARK_SQL_CATALOG_WAREHOUSE")) \
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID")) \
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY")) \
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("AWS_ENDPOINT")) \
        .config("spark.hadoop.fs.s3a.endpoint.region", os.getenv("AWS_REGION")) \
        .config("spark.hadoop.fs.s3a.path.style.access", os.getenv("AWS_PATH_STYLE_ACCESS")) \
        .getOrCreate()
    return spark


def create_branch(spark, catalog, name):
    spark.sql(f"CREATE BRANCH IF NOT EXISTS {name} IN {catalog} FROM main;")
    return f"Sucessfully created branch {name} in {catalog}"

def create_schema(spark, schema_name):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name};")


def create_or_merge_table(spark, df, schema, table, on_cols, partition_cols=None):
    table_location = f"{schema}.{table}"
    if not spark.catalog.tableExists(table_location): 
        if partition_cols:
            df.writeTo(table_location).partitionedBy(*partition_cols).createOrReplace()
        else:
            df.writeTo(table_location).createOrReplace()
    else:
        on_clause = " AND ".join([f"t.{col} = s.{col}" for col in on_cols])
        df.createOrReplaceTempView(f"temp_{table}") 
        spark.sql(f"""
                MERGE INTO {table_location} s 
                USING temp_{table} t 
                ON {on_clause}
                WHEN NOT MATCHED THEN INSERT *;
                """)
    return f"Sucessfully created/merge table {table_location}"

def map_url(path_col):
    prefix = "https://raw.communitydragon.org/latest/plugins/rcp-be-lol-game-data/global/default/"
    return F.concat(F.lit(prefix), F.lower(F.regexp_replace(path_col, "/lol-game-data/assets/", "")))

def upsert_dim(spark, df, schema, table, natural_key, hash_cols):
    on_clause = " AND ".join([f"s.{col} = d.{col}" for col in natural_key])
    condition = " AND ".join([f"d.{col} IS NULL" for col in natural_key])
    hash_key = ",".join([f"s.{col}" for col in natural_key])
    hash_value = ",".join([f"s.{col}" for col in hash_cols])
    table_location = f"{schema}.dim_{table}"
    df.createOrReplaceTempView(f"staging_{table}")
    spark.sql(f"""
    MERGE INTO 
        {table_location} d
    USING 
        staging_{table} s
    ON 
        {on_clause} AND d.is_current = true
    WHEN MATCHED AND 
        d.hash_value <> md5(concat_ws('|', {hash_value}))
    THEN UPDATE SET
        d.is_current = false,
        d.end_date = CURRENT_DATE()
    """)
    
    spark.sql(f"""
    INSERT INTO 
        {table_location}
    SELECT 
        md5(concat_ws('|', {hash_key}, CURRENT_DATE())) AS {table}_key,
        s.*,
        CURRENT_DATE(),
        DATE '9999-12-31',
        true,
        md5(concat_ws('|', {hash_value})) AS hash_value
    FROM 
        staging_{table} s
    LEFT JOIN 
        {table_location} d
    ON {on_clause} AND d.is_current = true
    WHERE 
        ({condition}) OR d.hash_value <> md5(concat_ws('|', {hash_value}));
        """)
    print(f"Successfully upsert table {table_location}!")