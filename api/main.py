import random
import uuid
from datetime import datetime
import json
import time

from fastapi.responses import StreamingResponse

from fastapi import FastAPI

from utils.logger import get_logger

log = get_logger("api")
app = FastAPI()

JENIS = ["top_up", "merchant_payment", "transfer", "buy_crypto"]
MERCHANT = ["warung", "ojol", "pulsa", "minimarket"]
KOTA = ["Jakarta", "Bandung", "Surabaya", "Medan"]


def buat_transaksi():
    jenis = random.choice(JENIS)
    return {
        "trx_id": "TRX-" + uuid.uuid4().hex[:8],
        "event_time": datetime.now().isoformat(timespec="seconds"),
        "user_id": f"U-{random.randint(1, 500):04d}",
        "trx_type": jenis,
        "amount_idr": random.randint(1, 100) * 5000,
        "merchant": random.choice(MERCHANT) if jenis == "merchant_payment" else None,
        "receiver_id": f"U-{random.randint(1, 500):04d}" if jenis == "transfer" else None,
        "city": random.choice(KOTA),
        "status": "failed" if random.random() < 0.03 else "success",
    }

def serangan_fraud():
    pelaku = f"U-{random.randint(1, 500):04d}"
    hasil = []
    for _ in range(random.randint(6, 10)):
        trx = buat_transaksi()
        trx["user_id"] = pelaku
        trx["trx_type"] = "transfer"
        trx["merchant"] = None
        trx["receiver_id"] = f"U-{random.randint(1, 500):04d}"
        hasil.append(trx)
    return hasil


@app.get("/transaction")
def ambil_transaksi():
    trx = buat_transaksi()
    log.info(f"generated {trx['trx_id']} type={trx['trx_type']}")
    return trx

def aliran_transaksi():
    while True:
        if random.random() < 0.01:
            daftar = serangan_fraud()
            log.warning(f"fraud burst by {daftar[0]['user_id']} x{len(daftar)}")
        else:
            daftar = [buat_transaksi()]
        for trx in daftar:
            log.info(f"streamed {trx['trx_id']} user={trx['user_id']} type={trx['trx_type']}")
            yield json.dumps(trx) + "\n"
        time.sleep(1)


@app.get("/stream")
def stream():
    return StreamingResponse(aliran_transaksi(), media_type="application/x-ndjson")