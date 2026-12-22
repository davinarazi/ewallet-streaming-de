import json
import logging
import time
from pathlib import Path

import pandas as pd
from google.cloud import bigquery

log = logging.getLogger("bq_loader")

LAKE = Path("/opt/airflow/project_data/lake")
CATATAN_DIR = Path("/opt/airflow/project_data/loaded")
PROJECT = "ewallet-streaming"
DATASET = "ewallet"


def baca_catatan(folder):
    file = CATATAN_DIR / f"{folder}.json"
    if file.exists():
        return set(json.loads(file.read_text()))
    return set()


def simpan_catatan(folder, sudah):
    CATATAN_DIR.mkdir(parents=True, exist_ok=True)
    file = CATATAN_DIR / f"{folder}.json"
    file.write_text(json.dumps(sorted(sudah)))


def muat_folder(folder, tabel):
    sudah = baca_catatan(folder)
    batas = time.time() - 60
    baru = [
        f.name
        for f in sorted((LAKE / folder).glob("part-*.parquet"))
        if f.name not in sudah and f.stat().st_mtime < batas
    ]
    if not baru:
        log.info(f"{folder}: no new files")
        return 0

    df = pd.concat(
        
        [pd.read_parquet(LAKE / folder / nama) for nama in baru],
        ignore_index=True,
    )
    for kolom in df.select_dtypes(include="datetime").columns:
        df[kolom] = df[kolom].dt.tz_localize("UTC")

    client = bigquery.Client(project=PROJECT)
    config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
    tujuan = f"{PROJECT}.{DATASET}.{tabel}"
    client.load_table_from_dataframe(df, tujuan, job_config=config).result()

    simpan_catatan(folder, sudah | set(baru))
    log.info(f"{folder}: loaded {len(baru)} files, {len(df)} rows into {tabel}")
    return len(df)

def cek_kesegaran(folder, maks_menit=5):
    files = list((LAKE / folder).glob("part-*.parquet"))
    if not files:
        raise ValueError(f"{folder}: lake is empty")
    terbaru = max(f.stat().st_mtime for f in files)
    umur_menit = (time.time() - terbaru) / 60
    log.info(f"{folder}: newest file is {umur_menit:.1f} minutes old")
    if umur_menit > maks_menit:
        raise ValueError(f"{folder}: data is stale ({umur_menit:.0f} min). Is Spark running?")