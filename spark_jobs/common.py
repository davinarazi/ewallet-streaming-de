import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import LongType, StringType, StructField, StructType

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