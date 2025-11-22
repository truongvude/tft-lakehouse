import os
from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from utils.common import get_jars
from airflow.sensors.external_task import ExternalTaskSensor

AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
SPARK_JOB_FOLDER = f"{AIRFLOW_HOME}/dags/spark-job/gold"
ZIP_FILE_LOCATION = F"{AIRFLOW_HOME}/dags/spark-job/utils.zip"

spark_jar = get_jars(AIRFLOW_HOME)

transform_gold_dag = DAG(
    dag_id = "transform_gold",
    start_date=datetime(2025, 9, 2),
    end_date=datetime(2025, 10, 1),
    render_template_as_native_obj=True,
    max_active_runs=2,
    catchup=True,
    schedule="@daily"
    )


with transform_gold_dag:

    wait_for_transform_silver_complete = ExternalTaskSensor(
        task_id="wait_for_transform_silver_complete_task",
        external_dag_id="transform_silver",
        poke_interval=60,
        mode="reschedule"
        )
    

    spark_submit_gold_dim = SparkSubmitOperator.partial(
        task_id="spark_submit_gold_dim_task",
        pool="spark_pool",
        conn_id='spark_default',
        jars=spark_jar,
        py_files=ZIP_FILE_LOCATION,
        deploy_mode="client",
        total_executor_cores=1,
        executor_cores=1
        ).expand(
            application=[
                os.path.join(SPARK_JOB_FOLDER, "gold_dim_champion.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_dim_companion.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_dim_item.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_dim_trait.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_dim_match.py")
                ]
        )

    spark_submit_gold_fact = SparkSubmitOperator.partial(
        task_id="spark_submit_gold_fact_task",
        pool="spark_pool",
        conn_id='spark_default',
        jars=spark_jar,
        py_files=ZIP_FILE_LOCATION,
        deploy_mode="client",
        total_executor_cores=1,
        executor_cores=1,
        application_args=[
            "--ingest_date",
            "{{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}"
        ]
        ).expand(
            application=[
                os.path.join(SPARK_JOB_FOLDER, "gold_fact_companions_players.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_fact_participants_matches.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_fact_traits_players.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_fact_units_items.py"),
                os.path.join(SPARK_JOB_FOLDER, "gold_fact_units.py")
                ]
        )


    wait_for_transform_silver_complete >> spark_submit_gold_dim >> spark_submit_gold_fact