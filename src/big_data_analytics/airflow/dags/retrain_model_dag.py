from datetime import datetime

from airflow import DAG
from airflow.decorators import task

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 10, 1),
    # every run saves a new model version, so a failed run is not repeated
    "retries": 0,
}

with DAG(
    "retrain_model",
    default_args=default_args,
    description="Retrain the anomaly model on historical data and new batches",
    schedule="0 8,20 * * *",  # twice a day, UTC
    max_active_runs=1,
    catchup=False,
) as dag:

    @task(pool="spark")
    def retrain_model():
        from big_data_analytics.batch_layer.retrain_model import ModelRetrainer

        ModelRetrainer().run()

    retrain_model()
