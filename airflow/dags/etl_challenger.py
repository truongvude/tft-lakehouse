import os
import logging
from datetime import datetime
from airflow import DAG
from airflow.sdk import task
from utils.extract_data import get_list_challenger, get_all_match, get_all_match_info, get_raw_dim
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from utils.airflow_utils import get_yesterday_date, get_headers, get_jars

BUCKET_NAME = "s3://lakehouse"
RANK = "master"
QUEUE = "RANKED_TFT"
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
OUTPUT_PATH_RAW = os.path.join(AIRFLOW_HOME, f"data/raw/")
SPARK_JOB_FOLDER = f"{AIRFLOW_HOME}/dags/spark-job/"

logger = logging.getLogger(__name__)
spark_jar = get_jars(AIRFLOW_HOME)

list_assets = ["tftchampions", "tfttraits", "tftitems", "companions"]
string_assets = ','.join(map(str, list_assets))


dag = DAG(dag_id = "ETL_master_league_stg11",
          start_date=datetime(2025, 9, 1),
          end_date=datetime(2025, 9, 2),
          render_template_as_native_obj=True,
          max_active_runs=1,
          catchup=True,
          schedule="@daily")

with dag:

    @task
    def get_dim_task(name):
        run_date = get_yesterday_date()
        folder = f"{run_date.strftime('%Y-%m-%d')}/raw_dimension/"
        path = os.path.join(
            OUTPUT_PATH_RAW, 
            folder) 
        
        get_raw_dim(name, 
                    path)
        
        return path
    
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
    def sync_files_to_s3():
        run_date = get_yesterday_date()
        folder_location = f"raw/{run_date.strftime("%Y-%m-%d")}/"
        full_local_path = os.path.join(AIRFLOW_HOME, "data", folder_location)
        s3_path = os.path.join(BUCKET_NAME, folder_location)
        return f"aws s3 sync {full_local_path} {s3_path} --endpoint-url http://minio:9000"
    
    init_lakehouse_task = SparkSubmitOperator(
    task_id="init_lakehouse_task",
    application=os.path.join(SPARK_JOB_FOLDER, "init_lakehouse.py"),
    py_files=os.path.join(SPARK_JOB_FOLDER, "utils.zip"),
    conn_id="spark_default",
    jars=spark_jar,
    deploy_mode="client")

    spark_submit_bronze_assets = SparkSubmitOperator(
        task_id="spark_submit_bronze_assets_task",
        application=os.path.join(SPARK_JOB_FOLDER, "bronze_assets.py"),
        py_files=os.path.join(SPARK_JOB_FOLDER, "utils.zip"),
        conn_id="spark_default",
        jars=spark_jar,
        application_args=[
            "--string_assets", string_assets,
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--input_path", f"s3a://lakehouse/raw/{{{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}}}/raw_dimension/"                                    
        ],
        deploy_mode="client"
    )

    spark_submit_bronze_matches_info = SparkSubmitOperator(
        task_id="spark_submit_bronze_matches_info_task",
        application=os.path.join(SPARK_JOB_FOLDER, "bronze_matches_info.py"),
        py_files=os.path.join(SPARK_JOB_FOLDER, "utils.zip"),
        conn_id="spark_default",
        jars=spark_jar,
        application_args=[
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--rank", RANK,
            "--input_path", f"s3a://lakehouse/raw/{{{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}}}/{QUEUE.lower()}/{RANK}/match_info"                                    
        ],
        deploy_mode="client"
    )

    spark_submit_silver_dim = SparkSubmitOperator.partial(task_id="spark_submit_silver_dim_task",
                                                          pool="spark_pool",
                                                          conn_id='spark_default',
                                                          jars=spark_jar,
                                                          py_files=f"{AIRFLOW_HOME}/dags/spark-job/utils.zip",
                                                          deploy_mode="client",
                                                          application_args=["--current_date", 
                                                                            "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
                                                                            "--schema", 
                                                                            "silver"]).expand(application=[os.path.join(SPARK_JOB_FOLDER, "silver_traits.py"),
                                                                                                           os.path.join(SPARK_JOB_FOLDER, "silver_items.py"),
                                                                                                           os.path.join(SPARK_JOB_FOLDER, "silver_companions.py"),
                                                                                                           os.path.join(SPARK_JOB_FOLDER, "silver_champions.py")])
    spark_submit_silver = SparkSubmitOperator(
        task_id="spark_submit_silver_task",
        application=os.path.join(SPARK_JOB_FOLDER, "silver.py"),
        py_files=os.path.join(SPARK_JOB_FOLDER, "utils.zip"),
        conn_id="spark_default",
        jars=spark_jar,
        application_args=[
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--rank", RANK,
            "--schema", "silver"
        ],
        deploy_mode="client",
    )

    spark_submit_gold_dim = SparkSubmitOperator.partial(task_id="spark_submit_gold_dim_task",
                                                          pool="spark_pool",
                                                          conn_id='spark_default',
                                                          jars=spark_jar,
                                                          py_files=f"{AIRFLOW_HOME}/dags/spark-job/utils.zip",
                                                          deploy_mode="client").expand(application=[os.path.join(SPARK_JOB_FOLDER, "gold_dim_champion.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_dim_companion.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_dim_item.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_dim_trait.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_dim_match.py")])

    spark_submit_gold_fact = SparkSubmitOperator.partial(task_id="spark_submit_gold_fact_task",
                                                          pool="spark_pool",
                                                          conn_id='spark_default',
                                                          jars=spark_jar,
                                                          py_files=f"{AIRFLOW_HOME}/dags/spark-job/utils.zip",
                                                          deploy_mode="client",
                                                          application_args=["--ingest_date", 
                                                                            "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}"]) \
                                                                                .expand(application=[os.path.join(SPARK_JOB_FOLDER, "gold_fact_companions_players.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_fact_participants_matches.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_fact_traits_players.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_fact_units_items.py"),
                                                                                                    os.path.join(SPARK_JOB_FOLDER, "gold_fact_units.py")])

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
        ])
    
    list_match_region = get_all_match_task.expand(list_player_region=list_player_per_server)
    ( 
        get_all_match_info_task.expand(list_match_region=list_match_region) 
        >> sync_files_to_s3() 
        >> init_lakehouse_task
        >> spark_submit_bronze_assets 
        >> spark_submit_bronze_matches_info 
        >> spark_submit_silver_dim 
        >> spark_submit_silver 
        >> spark_submit_gold_dim
        >> spark_submit_gold_fact
    )