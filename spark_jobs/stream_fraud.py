import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, count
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

spark = (
    SparkSession.builder.appName("stream_transaksi")
    .config("spark.jars.packages", KAFKA_PKG)
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "transaksi")
    .option("startingOffsets", "earliest")
    .load()
)

trx = (
    df.select(from_json(col("value").cast("string"), SKEMA_TRX).alias("data"))
    .select("data.*")
    .withColumn("event_time", to_timestamp("event_time"))
)

fraud = (
    trx.filter(col("trx_type") == "transfer")
    .withWatermark("event_time", "2 minutes")
    .groupBy(window("event_time", "1 minute"), col("user_id"))
    .agg(count("*").alias("jumlah_transfer"))
    .filter(col("jumlah_transfer") > 5)
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "user_id",
        "jumlah_transfer",
    )
)

query = (
    fraud.writeStream.format("parquet")
    .outputMode("append")
    .option("path", "data/lake/fraud_alerts")
    .option("checkpointLocation", "data/checkpoints/fraud_alerts")
    .trigger(processingTime="1 minute")
    .start()
)
query.awaitTermination()