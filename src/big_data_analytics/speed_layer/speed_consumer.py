import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, LongType

logger = logging.getLogger(__name__)

from big_data_analytics.config import *

FORMAT = "org.apache.spark.sql.cassandra"


class SpeedStreamConsumer:
    def __init__(self):
        self.spark = (
            SparkSession.builder.appName("SpeedStreamConsumer")
            .config("spark.jars.packages", SPARK_CONFIG)
            .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
            .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
            .config("spark.cassandra.connection.host", CASSANDRA_HOST)
            .config("spark.cassandra.connection.port", str(CASSANDRA_PORT))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
            .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
            .config("spark.hadoop.fs.s3a.attempts.maximum", "2")
            .config("spark.hadoop.fs.s3a.retry.limit", "2")
            .config(
                "spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
            )
            .getOrCreate()
        )

    def _consume(self) -> tuple[DataFrame, DataFrame]:
        logger.info(f"Consuming messages from topic {TRANSACTION_TOPIC}")
        df_transactions = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKER)
            .option("subscribe", TRANSACTION_TOPIC)
            .option("startingOffsets", "earliest")
            .load()
            .select(
                from_json(col("value").cast("string"), TRANSACTIONS_SCHEMA).alias(
                    "data"
                )
            )
            .select("data.*")
        )

        logger.info(f"Consuming messages from topic {LOGIN_TOPIC}")
        df_logins = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKER)
            .option("subscribe", LOGIN_TOPIC)
            .option("startingOffsets", "earliest")
            .load()
            .select(from_json(col("value").cast("string"), LOGINS_SCHEMA).alias("data"))
            .select("data.*")
        )

        return df_transactions, df_logins

    def _clean_transactions(self, df: DataFrame) -> DataFrame:
        df = df.dropDuplicates()

        for col_name in ("amount", "oldbalanceOrg", "newbalanceOrig"):
            if col_name in df.columns:
                df = df.withColumn(col_name, F.col(col_name).cast(DoubleType()))

        if {"amount", "oldbalanceOrg", "newbalanceOrig"}.issubset(df.columns):
            df = df.withColumn(
                "amount",
                F.when(
                    F.col("amount").isNull(),
                    F.abs(F.col("oldbalanceOrg") - F.col("newbalanceOrig")),
                ).otherwise(F.col("amount")),
            )

        if {"amount", "oldbalanceOrg", "newbalanceOrig", "type"}.issubset(df.columns):
            df = df.withColumn(
                "oldbalanceOrg",
                F.when(
                    F.col("oldbalanceOrg").isNull()
                    & F.col("type").isin(["CASH_OUT", "PAYMENT", "TRANSFER"]),
                    F.col("newbalanceOrig") + F.col("amount"),
                ).otherwise(F.col("oldbalanceOrg")),
            ).withColumn(
                "oldbalanceOrg",
                F.when(
                    F.col("oldbalanceOrg").isNull() & F.col("type").isin(["CASH_IN"]),
                    F.col("newbalanceOrig") - F.col("amount"),
                ).otherwise(F.col("oldbalanceOrg")),
            )

        if "newbalanceOrig" in df.columns:
            df = df.withColumn(
                "newbalanceOrig",
                F.when(
                    F.col("newbalanceOrig").isNull()
                    & F.col("type").isin(["CASH_OUT", "PAYMENT", "TRANSFER"]),
                    F.col("oldbalanceOrg") - F.col("amount"),
                ).otherwise(F.col("newbalanceOrig")),
            ).withColumn(
                "newbalanceOrig",
                F.when(
                    F.col("newbalanceOrig").isNull() & F.col("type").isin(["CASH_IN"]),
                    F.col("oldbalanceOrg") + F.col("amount"),
                ).otherwise(F.col("newbalanceOrig")),
            )

        df = df.withColumn(
            "origin_balance_emptied",
            F.when(
                (F.col("oldbalanceOrg") > 0)
                & (
                    F.abs(F.col("amount") - F.col("oldbalanceOrg"))
                    <= (1e-6 + 1e-9 * F.abs(F.col("oldbalanceOrg")))
                ),
                1,
            )
            .otherwise(0)
            .cast(IntegerType()),
        )

        return df.filter(F.col("step").isNotNull() & F.col("event_time").isNotNull())

    def _clean_logins(self, df: DataFrame) -> DataFrame:
        return df.dropDuplicates().filter(
            F.col("step").isNotNull()
            & F.col("account_id").isNotNull()
            & F.col("event_id").isNotNull()
        )

    def write_to_cassandra(self, df: DataFrame, table: str) -> None:
        df.write.format(FORMAT).mode("append").options(
            table=table, keyspace=KEYSPACE
        ).save()

    def _process_transactions_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        cleaned = self._clean_transactions(batch_df)
        cleaned.persist()
        try:
            cnt = cleaned.count()
            logger.info(f"[TX batch {batch_id}] {cnt} cleaned rows")
            if cnt == 0:
                return

            self._transactions_by_step(cleaned)
            # TODO: MODEL PREDICT
        finally:
            cleaned.unpersist()

    def _transactions_by_step(self, df: DataFrame):
        # TODO: MODEL PREDICT -> is fraud, anomaly score, is anomaly, model version
        df_prep = (
            df.withColumn("step", F.col("step").cast(IntegerType()))
            .withColumn("event_time", F.col("event_time").cast(LongType()))
            .withColumn("tx_id", F.expr("uuid()"))
            .withColumn("second_offset", F.col("second_offset").cast(IntegerType()))
            .withColumn("type", F.col("type").cast("string"))
            .withColumn("amount", F.col("amount").cast(DoubleType()))
            .withColumn("name_orig", F.col("nameOrig").cast("string"))
            .withColumn("oldbalance_org", F.col("oldbalanceOrg").cast(DoubleType()))
            .withColumn("newbalance_orig", F.col("newbalanceOrig").cast(DoubleType()))
            .withColumn("name_dest", F.col("nameDest").cast("string"))
            .withColumn("oldbalance_dest", F.col("oldbalanceDest").cast(DoubleType()))
            .withColumn("newbalance_dest", F.col("newbalanceDest").cast(DoubleType()))
            .withColumn("is_late", F.lit(None).cast(BooleanType()))
            .withColumn("anomaly_score", F.lit(None).cast(DoubleType()))
            .withColumn("is_anomaly", F.lit(None).cast(BooleanType()))
            .withColumn("model_version", F.lit(None).cast("string"))
            .withColumn("scored_at", F.current_timestamp())
            .withColumn("is_fraud", F.lit(None).cast(BooleanType()))
        ).select(
            "step",
            "event_time",
            "tx_id",
            "second_offset",
            "type",
            "amount",
            "name_orig",
            "oldbalance_org",
            "newbalance_orig",
            "name_dest",
            "oldbalance_dest",
            "newbalance_dest",
            "is_late",
            "anomaly_score",
            "is_anomaly",
            "model_version",
            "scored_at",
            "is_fraud",
        )

        self.write_to_cassandra(df_prep, table="transactions_by_step")

    def _process_login_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        cleaned = self._clean_logins(batch_df)
        cleaned.persist()
        try:
            cnt = cleaned.count()
            logger.info(f"[LOGIN batch {batch_id}] {cnt} cleaned rows")
            if cnt == 0:
                return
            self._login_events_by_account(cleaned)
        finally:
            cleaned.unpersist()

    def _login_events_by_account(self, df: DataFrame):
        df_prep = (
            df.withColumn("account_id", F.col("account_id").cast("string"))
            .withColumn("event_time", F.col("event_time").cast(LongType()))
            .withColumn("event_id", F.col("event_id").cast("string"))
            .withColumn("step", F.col("step").cast(IntegerType()))
            .withColumn("second_offset", F.col("second_offset").cast(IntegerType()))
            .withColumn("event_type", F.col("event_type").cast("string"))
            .withColumn("device_id", F.col("device_id").cast("string"))
            .withColumn("device_type", F.col("device_type").cast("string"))
            .withColumn("operating_system", F.col("operating_system").cast("string"))
            .withColumn("browser", F.col("browser").cast("string"))
            .withColumn("device_info", F.col("device_info").cast("string"))
            .withColumn("screen_resolution", F.col("screen_resolution").cast("string"))
        ).select(
            "account_id",
            "event_time",
            "event_id",
            "step",
            "second_offset",
            "event_type",
            "device_id",
            "device_type",
            "operating_system",
            "browser",
            "device_info",
            "screen_resolution",
        )

        self.write_to_cassandra(df_prep, table="login_events_by_account")

    def run(self):
        logger.info("Starting speed stream consumer")
        df_transactions, df_logins = self._consume()

        logger.info("Transactions query")
        df_transactions.writeStream.foreachBatch(
            self._process_transactions_batch
        ).option("checkpointLocation", "s3a://checkpoints/speed-transactions/").start()

        logger.info("Logins query")
        df_logins.writeStream.foreachBatch(self._process_login_batch).option(
            "checkpointLocation", "s3a://checkpoints/speed-logins/"
        ).start()

        self.spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
    )
    logger = logging.getLogger(__name__)

    consumer = SpeedStreamConsumer()
    consumer.run()
