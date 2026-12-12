from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
}

with DAG(
    "stream_to_minio",
    default_args=default_args,
    description="Consume messages from Kafka, clean the data, save to Minio",
    schedule=timedelta(minutes=3),
    max_active_runs=1,
    catchup=False,
) as dag:

    @task
    def upload_streams_to_minio():
        from batch_layer.stream_consumer import consume  # type: ignore

        consume()

    @task
    def clean_data():
        from batch_layer.preprocessing import DataCleaner  # type: ignore

        data_cleaner = DataCleaner()
        data_cleaner.run()

    upload_task = upload_streams_to_minio()
    clean_data_task = clean_data()

    upload_task >> clean_data_task
