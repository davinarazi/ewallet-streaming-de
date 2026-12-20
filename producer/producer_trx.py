import json
import time

import requests
from kafka import KafkaProducer

from utils.logger import get_logger

log = get_logger("producer_trx")
URL = "http://127.0.0.1:8000/stream"
TOPIC = "transaksi"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda d: json.dumps(d).encode("utf-8"),
)

try:
    while True:
        try:
            with requests.get(URL, stream=True, timeout=10) as resp:
                resp.raise_for_status()
                log.info("connected to API")
                for baris in resp.iter_lines():
                    if not baris:
                        continue
                    trx = json.loads(baris)
                    producer.send(TOPIC, trx)
                    log.info(f"sent {trx['trx_id']} to {TOPIC}")
            log.warning("stream ended by API")
        except requests.RequestException as e:
            log.error(f"api error: {e}")
        log.info("reconnecting in 5 seconds")
        time.sleep(5)
except KeyboardInterrupt:
    log.info("stopping producer")
finally:
    producer.flush()
    producer.close()