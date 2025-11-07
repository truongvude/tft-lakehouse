import os
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as F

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


def merge_table(spark, df, schema, table, on_cols):
    table_location = f"{schema}.{table}"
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

def upsert_dim(spark, df, schema, table, natural_key, hash_cols, current_date):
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
        d.end_date = date_sub(DATE '{current_date}', 1)
    """)
    
    spark.sql(f"""
    INSERT INTO 
        {table_location}
    SELECT 
        md5(concat_ws('|', {hash_key}, {current_date})) AS {table}_key,
        s.*,
        DATE '{current_date}',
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