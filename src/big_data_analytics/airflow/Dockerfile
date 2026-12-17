FROM apache/airflow:2.10.3-python3.12

USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

USER airflow
ARG AIRFLOW_VERSION=2.10.3
ARG PYTHON_VERSION=3.12
RUN pip install --no-cache-dir \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
  apache-airflow-providers-apache-spark confluent-kafka pandas python-dotenv pyspark==3.5.3

COPY --chown=airflow:root src/big_data_analytics/config.py /tmp/jars/big_data_analytics/config.py
COPY --chown=airflow:root src/big_data_analytics/batch_layer/config.py /tmp/jars/big_data_analytics/batch_layer/config.py
RUN cd /tmp/jars \
  && touch big_data_analytics/__init__.py \
  && python -c "from big_data_analytics.batch_layer.config import SPARK_CONFIG; \
from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', SPARK_CONFIG).getOrCreate().stop()" \
  && rm -rf /tmp/jars