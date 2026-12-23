import logging
import os

import clickhouse_connect
import pandas as pd
from google.cloud import bigquery

log = logging.getLogger(__name__)
PROJECT = os.environ["GCP_PROJECT"]
TABEL = ["fct_transactions", "mart_hourly_summary"]


def sinkron_clickhouse():
    bq = bigquery.Client(project=PROJECT)
    ch = clickhouse_connect.get_client(
        host=os.environ["CLICKHOUSE_HOST"],
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database="ewallet",
    )
    for tabel in TABEL:
        df = bq.query(f"select * from `{PROJECT}.ewallet_dbt.{tabel}`").to_dataframe(
            create_bqstorage_client=False
        )
        for kolom in df.columns:
            if str(df[kolom].dtype) == "dbdate":
                df[kolom] = pd.to_datetime(df[kolom]).dt.date
        ch.command(f"TRUNCATE TABLE {tabel}")
        ch.insert_df(tabel, df)
        log.info(f"synced {tabel}: {len(df)} rows")