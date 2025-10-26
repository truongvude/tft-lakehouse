import os
import logging
from datetime import datetime
from airflow import DAG
from airflow.sdk import task
from utils.extract_data import get_list_challenger, get_all_match, get_all_match_info
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from utils.airflow_utils import get_yesterday_date, get_headers

BUCKET_NAME = "s3://lakehouse"
RANK = "master"
QUEUE = "RANKED_TFT"
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
OUTPUT_PATH_RAW = os.path.join(AIRFLOW_HOME, f"data/raw/")
HEADERS_BASE = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.0.0",
    "Accept-Language": "en-US,en;q=0.9,vi;q=0.8,en-GB;q=0.7",
    "Accept-Charset": "application/x-www-form-urlencoded; charset=UTF-8",
    "Origin": "https://developer.riotgames.com"
}

spark_conf = {
    "spark.driver.memory": "3g",
    "spark.executor.memory": "7g",
    "spark.hadoop.fs.s3a.access.key": "iamadmin",
    "spark.hadoop.fs.s3a.secret.key": "iampassword",
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
    "spark.hadoop.fs.s3a.path.style.access": "true"
}

spark_jar = f"{AIRFLOW_HOME}/jars/hadoop-aws-3.3.4.jar,{AIRFLOW_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar"

logger = logging.getLogger(__name__)

dag = DAG(dag_id = "ETL_master_league_stg",
          start_date=datetime(2025, 9, 1),
          end_date=datetime(2025, 9, 2),
          render_template_as_native_obj=True,
          max_active_runs=1,
          catchup=True,
          schedule="@daily")

with dag:
    
    @task
    def get_list_challenger_task(server, region):
        run_date = get_yesterday_date()
        folder = f"{run_date.strftime('%Y-%m-%d')}/{QUEUE.lower()}/{RANK}/player/"
        path = os.path.join(
            OUTPUT_PATH_RAW, 
            folder) 
        headers = get_headers()
        _, list_player = get_list_challenger(
            path, server, 
            RANK, QUEUE, 
            headers
            )
        
        return {"list_player": list_player[:1], "region": region}
    
    @task
    def get_all_match_task(list_player_region):
        list_player = list_player_region["list_player"]
        region = list_player_region["region"]
        run_date = get_yesterday_date()
        folder = f"{run_date.strftime('%Y-%m-%d')}/{QUEUE.lower()}/{RANK}/match/"
        path = os.path.join(
            OUTPUT_PATH_RAW,
            folder
        )
        headers = get_headers()

        list_match = get_all_match(
            region, list_player, 
            f"{int(run_date.timestamp())}", 30, 
            path, headers
            )

        return {"list_match": list(list_match)[:1], "region": region}

    @task
    def get_all_match_info_task(list_match_region):
        list_match = list_match_region["list_match"]
        region = list_match_region["region"]
        run_date = get_yesterday_date()
        folder = f"{run_date.strftime('%Y-%m-%d')}/{QUEUE.lower()}/{RANK}/match_info/"
        path = os.path.join(
            OUTPUT_PATH_RAW,
            folder
        )
        headers = get_headers()
        get_all_match_info(
            list_match, 
            region, 
            path,
            headers
            )
        return path
    
    @task.bash
    def sync_file_to_s3(path):
        run_date = get_yesterday_date()
        folder_location = f"raw/{run_date.strftime("%Y-%m-%d")}/{QUEUE.lower()}/{RANK}/match_info/"
        s3_path = os.path.join(BUCKET_NAME, folder_location)
        return f"aws s3 sync {path[0]} {s3_path} --endpoint-url http://minio:9000"
    
    spark_submit_bronze = SparkSubmitOperator(
        task_id = "spark_submit_bronze_task",
        application = f"{AIRFLOW_HOME}/dags/spark-job/bronze.py",
        conf=spark_conf,
        conn_id="spark-default",
        jars=spark_jar,
        application_args=[
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--rank", RANK,
            "--input_path", f"s3a://lakehouse/raw/{{{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}}}/{QUEUE.lower()}/{RANK}/match_info"                                    
        ],
        deploy_mode="client"
    )


    list_player_per_server = get_list_challenger_task.expand_kwargs(
        [
            {"server": "oc1", "region": "sea"},
            {"server": "ru", "region": "europe"},
            {"server": "la1", "region": "americas"},
            {"server": "sg2", "region": "sea"},
            {"server": "tr1", "region": "europe"},
            {"server": "la2", "region": "americas"},
            {"server": "tw2", "region": "sea"},
            {"server": "eun1", "region": "europe"},
            {"server": "jp1", "region": "asia"},
            {"server": "br1", "region": "americas"},
            {"server": "vn2", "region": "sea"},
            {"server": "euw1", "region": "europe"},
            {"server": "kr", "region": "asia"},
            {"server": "na1", "region": "americas"}
        ])
    list_match_region = get_all_match_task.expand(list_player_region=list_player_per_server)
    path = get_all_match_info_task.expand(list_match_region=list_match_region)
    sync_file_to_s3(path) >> spark_submit_bronze
    