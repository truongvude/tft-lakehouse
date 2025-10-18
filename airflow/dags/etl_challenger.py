import os
import logging
from datetime import datetime
from airflow import DAG
from utils.extract_data import get_list_challenger, get_all_match, get_all_match_info
from utils.airflow_utils import get_yesterday_date, get_headers
from airflow.sdk import task

BUCKET_NAME = "s3://lakehouse"
RANK = "challenger"
QUEUE = "RANKED_TFT"
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow/")
OUTPUT_PATH_RAW = os.path.join(AIRFLOW_HOME, f"data/raw/")

logger = logging.getLogger(__name__)

dag = DAG(dag_id = "ETL_challenger",
          start_date=datetime(2025, 9, 2),
          render_template_as_native_obj=True,
          max_active_runs=1,
          schedule="@daily",
          catchup=True)

with dag:
    
    @task
    def get_list_challenger_task(server, region):
        run_date = get_yesterday_date()
        headers = get_headers()
        path = os.path.join(
            OUTPUT_PATH_RAW, 
            f"{run_date.strftime('%Y-%m-%d')}/{QUEUE.lower()}/{RANK}/player/") 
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
        path = os.path.join(
            OUTPUT_PATH_RAW,
            f"{run_date.strftime('%Y-%m-%d')}/{QUEUE.lower()}/{RANK}/match/"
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
        path = os.path.join(
            OUTPUT_PATH_RAW,
            f"{run_date.strftime('%Y-%m-%d')}/{QUEUE.lower()}/{RANK}/match_info/"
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
    sync_file_to_s3(path)


