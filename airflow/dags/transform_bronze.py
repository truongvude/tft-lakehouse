import os
from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from utils.common import get_jars
from airflow.sensors.external_task import ExternalTaskSensor

QUEUE = "RANKED_TFT"
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
SPARK_JOB_FOLDER = f"{AIRFLOW_HOME}/dags/spark-job/bronze"
ZIP_FILE_LOCATION = F"{AIRFLOW_HOME}/dags/spark-job/utils.zip"

spark_jar = get_jars(AIRFLOW_HOME)
list_assets = ["tftchampions", "tfttraits", "tftitems", "companions"]
string_assets = ','.join(map(str, list_assets))


transform_bronze_dag = DAG(
    dag_id = "transform_bronze",
    start_date=datetime(2025, 9, 2),
    end_date=datetime(2025, 10, 1),
    render_template_as_native_obj=True,
    max_active_runs=1,
    catchup=True,
    schedule="@daily"
    )


with transform_bronze_dag:

    wait_for_extract_complete = ExternalTaskSensor(
        task_id="wait_for_extract_complete_task",
        external_dag_id="extract_master_data",
        poke_interval=60,
        mode="reschedule"
    )

    spark_submit_bronze_assets = SparkSubmitOperator(
        task_id="spark_submit_bronze_assets_task",
        application=os.path.join(SPARK_JOB_FOLDER, "bronze_assets.py"),
        py_files=ZIP_FILE_LOCATION,
        conn_id="spark_default",
        jars=spark_jar,
        application_args=[
            "--string_assets", string_assets,
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--input_path", f"s3a://lakehouse/raw/{{{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}}}/raw_dimension/"                                    
        ],
        deploy_mode="client"
    )

    spark_submit_bronze_matches_info = SparkSubmitOperator.partial(
        task_id="spark_submit_bronze_matches_info_task",
        application=os.path.join(SPARK_JOB_FOLDER, "bronze_matches_info.py"),
        py_files=ZIP_FILE_LOCATION,
        conn_id="spark_default",
        jars=spark_jar,
        deploy_mode="client",
        pool="spark_pool",
        executor_memory="3G"
        ).expand(application_args=[
            [
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--rank", "challenger",
            "--input_path", 
            f"s3a://lakehouse/raw/{{{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}}}/{QUEUE.lower()}/challenger/match_info"
            ],
            [
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--rank", "grandmaster",
            "--input_path", 
            f"s3a://lakehouse/raw/{{{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}}}/{QUEUE.lower()}/grandmaster/match_info"                                    
            ],
            [
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--rank", "master",
            "--input_path", 
            f"s3a://lakehouse/raw/{{{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}}}/{QUEUE.lower()}/master/match_info"                                    
            ]])

    wait_for_extract_complete >> spark_submit_bronze_assets >> spark_submit_bronze_matches_info