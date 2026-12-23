from datetime import datetime, timedelta

from airflow.sdk import dag, task

from bq_loader import cek_kesegaran, muat_folder
from ch_sync import sinkron_clickhouse


@dag(
    dag_id="load_bigquery",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 12, 22),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
)
def load_bigquery():
    @task
    def load_transaksi():
        return muat_folder("transaksi", "raw_transaksi")

    @task
    def load_btc():
        return muat_folder("harga_btc", "raw_harga_btc")

    @task
    def load_fraud():
        return muat_folder("fraud_alerts", "raw_fraud_alerts")

    @task(retries=0)
    def cek_transaksi():
        cek_kesegaran("transaksi")

    @task(retries=0)
    def cek_btc():
        cek_kesegaran("harga_btc")

    @task.bash
    def dbt_build():
        return (
            "cd /opt/airflow/ewallet_dbt && "
            "/home/airflow/dbt_venv/bin/dbt build "
            "--profiles-dir /opt/airflow/dbt_profiles "
            "--log-path /opt/airflow/logs/dbt"
        )

    @task
    def sync_clickhouse():
        sinkron_clickhouse()

    [load_transaksi(), load_btc(), load_fraud()] >> dbt_build() >> sync_clickhouse()
    cek_transaksi()
    cek_btc()


load_bigquery()