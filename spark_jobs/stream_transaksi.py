from pyspark.sql.functions import to_timestamp

from spark_jobs.common import SKEMA_TRX, baca_kafka, buat_spark, pantau

spark = buat_spark("stream_transaksi")
trx = baca_kafka(spark, "transaksi", SKEMA_TRX).withColumn(
    "event_time", to_timestamp("event_time")
)

query = (
    trx.writeStream.format("parquet")
    .option("path", "data/lake/transaksi")
    .option("checkpointLocation", "data/checkpoints/transaksi")
    .trigger(processingTime="1 minute")
    .start()
)
pantau(query, "spark_transaksi")