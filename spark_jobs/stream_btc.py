import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, timestamp_seconds
from pyspark.sql.types import LongType, StringType, StructField, StructType

KAFKA_PKG = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

SKEMA_BTC = StructType([
    StructField('pair', StringType()),
    StructField('price_idr', LongType()),
    StructField('server_time', LongType())
])

spark = (
    SparkSession.builder.appName("baca_kafka")
    .config("spark.jars.packages", KAFKA_PKG)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "harga_btc")
    .option("startingOffsets", "earliest")
    .load()
)

btc = (
    df.select(from_json(col("value").cast("string"), SKEMA_BTC).alias("data"))
    .select("data.*")
    .withColumn("price_time", timestamp_seconds("server_time"))
)

query = (
    btc.writeStream.format("parquet")
    .option("path", "data/lake/harga_btc")
    .option("checkpointLocation", "data/checkpoints/harga_btc")
    .trigger(processingTime="1 minute")
    .start()
)
query.awaitTermination()