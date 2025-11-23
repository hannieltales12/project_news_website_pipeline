from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator

from news_website_pipeline.tasks.landing_news_theguardian_task import (
    LandingNewsTheguardianTask,
)

from news_website_pipeline.tasks.raw_news_theguardian_task import (
    RawNewsTheguardianTask,
)

from news_website_pipeline.tasks.load_news_theguardian_task import (
    LoadNewsTheguardianTask,
)


from news_website_pipeline.tools.const.pipeline import Pipeline

default_args = {
    "start_date": datetime(2024, 1, 1),
    "retries": 5,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id=Pipeline.DAG_NAME,
    description="Pipeline regarding news the guardian data",
    default_args=default_args,
    schedule_interval="0 4 * * *",
    catchup=False,
    max_active_runs=1,
    tags=[f"source: {Pipeline.SOURCE}"],
) as dag:

    start = DummyOperator(task_id="start")

    extract_news_theguardian = LandingNewsTheguardianTask(
        task_id="extract_news_theguardian_task",
        dag=dag,
    )

    transform_news_theguardian = RawNewsTheguardianTask(
        task_id="transform_news_theguardian_task",
        dag=dag,
    )

    load_news_theguardian = LoadNewsTheguardianTask(
        task_id="load_news_theguardian_task",
        dag=dag,
    )

    end = DummyOperator(task_id="end")

    (
        start
        >> extract_news_theguardian
        >> transform_news_theguardian
        >> load_news_theguardian
        >> end
    )
