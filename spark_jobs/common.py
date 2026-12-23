import time
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import LongType, StringType, StructField, StructType
from utils.logger import get_logger

KAFKA_PKG = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

SKEMA_TRX = StructType([
    StructField("trx_id", StringType()),
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("trx_type", StringType()),
    StructField("amount_idr", LongType()),
    StructField("merchant", StringType()),
    StructField("receiver_id", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
])

SKEMA_BTC = StructType([
    StructField("pair", StringType()),
    StructField("price_idr", LongType()),
    StructField("server_time", LongType()),
])


def buat_spark(nama_app):
    spark = (
        SparkSession.builder.appName(nama_app)
        .config("spark.jars.packages", KAFKA_PKG)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def baca_kafka(spark, topic, skema):
    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    return (
        df.select(from_json(col("value").cast("string"), skema).alias("data"))
        .select("data.*")
    )

def baca_kafka_mentah(spark, topic, skema):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS raw")
        .withColumn("data", from_json(col("raw"), skema))
        .select("raw", "data.*")
    )

def pantau(query, nama):
    log = get_logger(nama)
    log.info("stream started")
    batch_terakhir = -1
    try:
        while query.isActive:
            p = query.lastProgress
            if p and p["batchId"] != batch_terakhir:
                batch_terakhir = p["batchId"]
                log.info(f"batch={p['batchId']} rows={p['numInputRows']}")
            time.sleep(10)
        log.error(f"stream stopped: {query.exception()}")
    except KeyboardInterrupt:
        log.info("stopping stream")
        query.stop()