from big_data_analytics.config import *

SPARK_CONFIG = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
)


RAW_TX_PATH = "s3a://raw-transactions-data/"
RAW_LOGINS_PATH = "s3a://raw-logins-data/"
CLEAN_TX_PATH = "s3a://clean-transactions-data/"
CLEAN_LOGINS_PATH = "s3a://clean-logins-data/"
