import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

KAFKA_PKG = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

spark = (
    SparkSession.builder.appName("baca_kafka")
    .config("spark.jars.packages", KAFKA_PKG)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "transaksi")
    .option("startingOffsets", "latest")
    .load()
)

teks = df.select(col("value").cast("string").alias("json"))

query = (
    teks.writeStream.format("console")
    .option("truncate", False)
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()