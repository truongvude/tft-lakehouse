import os
from datetime import datetime
from airflow import DAG
from airflow.sdk import task
from utils.extract_data import get_list_challenger, get_all_match, get_all_match_info, get_raw_dim
from utils.airflow_utils import get_yesterday_date, get_headers

BUCKET_URL = "s3://lakehouse"
RANK = "grandmaster"
QUEUE = "RANKED_TFT"
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
OUTPUT_PATH_RAW = os.path.join(AIRFLOW_HOME, f"data/raw/")

list_assets = ["tftchampions", "tfttraits", "tftitems", "companions"]


extract_dag = DAG(
    dag_id = "extract_grandmaster_data",
    start_date=datetime(2025, 9, 1),
    end_date=datetime(2025, 9, 2),
    render_template_as_native_obj=True,
    max_active_runs=1,
    catchup=True,
    schedule="@daily"
    )

with extract_dag:

    @task
    def get_dim_task(name):
        run_date = get_yesterday_date()
        folder = f"{run_date.strftime('%Y-%m-%d')}/raw_dimension/"
        path = os.path.join(
            OUTPUT_PATH_RAW, 
            folder
            )
        
        get_raw_dim(name, 
                    path)
        
        return path
    
    @task
    def get_list_challenger_task(server, region):
        run_date = get_yesterday_date()
        folder = f"{run_date.strftime('%Y-%m-%d')}/{QUEUE.lower()}/{RANK}/player/"
        path = os.path.join(
            OUTPUT_PATH_RAW, 
            folder
            ) 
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
    def sync_files_to_s3():
        run_date = get_yesterday_date()
        folder_location = f"raw/{run_date.strftime("%Y-%m-%d")}/"
        full_local_path = os.path.join(AIRFLOW_HOME, "data", folder_location)
        s3_path = os.path.join(BUCKET_URL, folder_location)
        return f"aws s3 sync {full_local_path} {s3_path} --endpoint-url http://minio:9000"



    get_dim_task.expand(name=list_assets)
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
            ]
        )
    
    list_match_region = get_all_match_task.expand(list_player_region=list_player_per_server)
    get_all_match_info_task.expand(list_match_region=list_match_region) >> sync_files_to_s3()