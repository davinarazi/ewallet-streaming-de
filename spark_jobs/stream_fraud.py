from pyspark.sql.functions import to_timestamp,window,count,col

from spark_jobs.common import SKEMA_TRX, baca_kafka, buat_spark,pantau

spark = buat_spark("stream_fraud")
trx = baca_kafka(spark, "transaksi", SKEMA_TRX).withColumn(
    "event_time", to_timestamp("event_time")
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
pantau(query, "spark_fraud")


