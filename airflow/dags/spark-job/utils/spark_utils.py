import os
from pyspark.sql import SparkSession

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

