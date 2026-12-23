from pyspark.sql.functions import col, current_timestamp, to_timestamp

from spark_jobs.common import SKEMA_TRX, baca_kafka_mentah, buat_spark, pantau

spark = buat_spark("stream_transaksi")
df = baca_kafka_mentah(spark, "transaksi", SKEMA_TRX)

bagus = (
    df.filter(col("trx_id").isNotNull())
    .drop("raw")
    .withColumn("event_time", to_timestamp("event_time"))
)

rusak = df.filter(col("trx_id").isNull()).select(
    "raw", current_timestamp().alias("quarantined_at")
)

(
    rusak.writeStream.format("json")
    .option("path", "data/lake/_quarantine/transaksi")
    .option("checkpointLocation", "data/checkpoints/quarantine_transaksi")
    .trigger(processingTime="1 minute")
    .start()
)

query = (
    bagus.writeStream.format("parquet")
    .option("path", "data/lake/transaksi")
    .option("checkpointLocation", "data/checkpoints/transaksi")
    .trigger(processingTime="1 minute")
    .start()
)

pantau(query, "spark_transaksi")