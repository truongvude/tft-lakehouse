from datetime import timedelta
from airflow.operators.python import get_current_context
from airflow.sdk import Variable

HEADERS_BASE = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.0.0",
    "Accept-Language": "en-US,en;q=0.9,vi;q=0.8,en-GB;q=0.7",
    "Accept-Charset": "application/x-www-form-urlencoded; charset=UTF-8",
    "Origin": "https://developer.riotgames.com"
}

def get_jars(home_dir):
    spark_jar = f"{home_dir}/jars/hadoop-aws-3.3.4.jar,{home_dir}/jars/aws-java-sdk-bundle-1.12.262.jar,{home_dir}/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar,{home_dir}/jars/nessie-spark-extensions-3.5_2.12-0.104.5.jar"
    return spark_jar

def get_headers():
    return {**HEADERS_BASE, "X-Riot-Token": Variable.get("RIOT_API_KEY")}

def get_yesterday_date():
    context = get_current_context()
    return context["logical_date"] - timedelta(days=1)