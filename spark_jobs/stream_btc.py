from pyspark.sql.functions import timestamp_seconds

from spark_jobs.common import SKEMA_BTC, baca_kafka, buat_spark, pantau

spark = buat_spark('stream_btc')
btc = baca_kafka(spark, 'harga_btc', SKEMA_BTC).withColumn("price_time", timestamp_seconds("server_time"))

query = (
    btc.writeStream.format("parquet")
    .option("path", "data/lake/harga_btc")
    .option("checkpointLocation", "data/checkpoints/harga_btc")
    .trigger(processingTime="1 minute")
    .start()
)
pantau(query, "spark_btc")

