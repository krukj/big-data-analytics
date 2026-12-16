import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, from_json

logger = logging.getLogger(__name__)

from big_data_analytics.config import *

KAFKA_BROKER = "kafka:19092"


class SpeedStreamConsumer:
    def __init__(self):
        self.spark = (
            SparkSession.builder.appName("SpeedStreamConsumer")
            .config("spark.jars.packages", SPARK_CONFIG)
            .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
            .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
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

        return df

    def _clean_logins(self, df: DataFrame) -> DataFrame:
        return df.dropDuplicates()

    def _process_transactions_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        cleaned = self._clean_transactions(batch_df)
        cnt = cleaned.count()
        logger.info(f"[TX batch {batch_id}] {cnt} cleaned rows")
        if cnt == 0:
            return
        cleaned.show(5, truncate=False)
        # TODO: MODEL
        # TODO: cassandra

    def _process_login_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        cleaned = self._clean_logins(batch_df)
        cnt = cleaned.count()
        logger.info(f"[LOGIN batch {batch_id}] {cnt} cleaned rows")
        if cnt == 0:
            return

        if cnt > 0:
            cleaned.show(5, truncate=False)
            logger.info("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!")
        # TODO: cassnadra

    def run(self):
        logger.info("Starting speed stream consumer")
        df_transactions, df_logins = self._consume()

        logger.info("Transactions query")
        trx_query = (  # noqa: F841
            df_transactions.writeStream.foreachBatch(self._process_transactions_batch)
            .option("checkpointLocation", "s3a://checkpoints/speed-transactions/")
            .start()
        )
        logger.info("Logins query")
        login_query = (  # noqa: F841
            df_logins.writeStream.foreachBatch(self._process_login_batch)
            .option("checkpointLocation", "s3a://checkpoints/speed-logins/")
            .start()
        )

        self.spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
    )
    logger = logging.getLogger(__name__)

    consumer = SpeedStreamConsumer()
    consumer.run()
