from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from big_data_analytics.config import *

SPARK_CONFIG = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.4,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    "com.datastax.spark:spark-cassandra-connector_2.12:3.4.1"
)

TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("step", IntegerType()),
        StructField("type", StringType()),
        StructField("amount", DoubleType()),
        StructField("nameOrig", StringType()),
        StructField("oldbalanceOrg", DoubleType()),
        StructField("newbalanceOrig", DoubleType()),
        StructField("nameDest", StringType()),
        StructField("oldbalanceDest", DoubleType()),
        StructField("newbalanceDest", DoubleType()),
    ]
)

LOGINS_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("account_id", StringType()),
        StructField("device_id", StringType()),
        StructField("event_type", StringType()),
        StructField("step", IntegerType()),
        StructField("second_offset", IntegerType()),
        StructField("event_time", IntegerType()),
        StructField("device_type", StringType()),
        StructField("operating_system", StringType()),
        StructField("browser", StringType()),
        StructField("device_info", StringType()),
        StructField("screen_resolution", StringType()),
    ]
)

RAW_TX_PATH = "s3a://raw-transactions-data/"
RAW_LOGINS_PATH = "s3a://raw-logins-data/"
CLEAN_TX_PATH = "s3a://clean-transactions-data/"
CLEAN_LOGINS_PATH = "s3a://clean-logins-data/"
