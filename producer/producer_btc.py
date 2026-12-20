import json
import time

import requests
from kafka import KafkaProducer

from utils.logger import get_logger

log = get_logger("producer_btc")
URL = "https://indodax.com/api/ticker/btcidr"
TOPIC = "harga_btc"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda d: json.dumps(d).encode("utf-8"),
)

try:
    while True:
        try:
            resp = requests.get(URL, timeout=10)
            resp.raise_for_status()
            t = resp.json()["ticker"]
            pesan = {
                "pair": "btcidr",
                "price_idr": int(t["last"]),
                "server_time": int(t["server_time"]),
            }
            producer.send(TOPIC, pesan)
            log.info(f"sent to {TOPIC}: {pesan}")
        except requests.RequestException as e:
            log.error(f"indodax error: {e}")
        time.sleep(5)
except KeyboardInterrupt:
    log.info("stopping producer")
finally:
    producer.flush()
    producer.close()