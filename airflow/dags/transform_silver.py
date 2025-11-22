import os
from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from utils.common import get_jars
from airflow.sensors.external_task import ExternalTaskSensor

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
SPARK_JOB_FOLDER = f"{AIRFLOW_HOME}/dags/spark-job/silver"
ZIP_FILE_LOCATION = F"{AIRFLOW_HOME}/dags/spark-job/utils.zip"

spark_jar = get_jars(AIRFLOW_HOME)

transform_silver_dag = DAG(
    dag_id = "transform_silver",
    start_date=datetime(2025, 9, 2),
    end_date=datetime(2025, 10, 1),
    render_template_as_native_obj=True,
    max_active_runs=1,
    catchup=True,
    schedule="@daily"
    )

with transform_silver_dag:

    wait_for_transform_bronze_complete = ExternalTaskSensor(
        task_id="wait_for_transform_bronze_complete_task",
        external_dag_id="transform_bronze",
        poke_interval=60,
        mode="reschedule"
        )

    init_lakehouse_task = SparkSubmitOperator(
        task_id="init_lakehouse_task",
        application=os.path.join(SPARK_JOB_FOLDER, "init_lakehouse.py"),
        py_files=ZIP_FILE_LOCATION,
        conn_id="spark_default",
        jars=spark_jar,
        deploy_mode="client"
    )

    spark_submit_silver_dim = SparkSubmitOperator.partial(
        task_id="spark_submit_silver_dim_task",
        pool="spark_pool",
        conn_id='spark_default',
        jars=spark_jar,
        py_files=ZIP_FILE_LOCATION,
        deploy_mode="client",
        application_args=[
            "--current_date", 
            "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--schema", 
            "silver"]
            ).expand(
                application=[
                    os.path.join(SPARK_JOB_FOLDER, "silver_traits.py"),
                    os.path.join(SPARK_JOB_FOLDER, "silver_items.py"),
                    os.path.join(SPARK_JOB_FOLDER, "silver_companions.py"),
                    os.path.join(SPARK_JOB_FOLDER, "silver_champions.py")
                    ]
                )
    
    spark_submit_silver = SparkSubmitOperator(
        task_id="spark_submit_silver_task",
        application=os.path.join(SPARK_JOB_FOLDER, "silver.py"),
        py_files=ZIP_FILE_LOCATION,
        conn_id="spark_default",
        jars=spark_jar,
        application_args=[
            "--ingest_date", "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
            "--schema", "silver"
        ],
        deploy_mode="client"
    )

    wait_for_transform_bronze_complete >> init_lakehouse_task >> spark_submit_silver_dim >> spark_submit_silver