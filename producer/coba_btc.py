import time

import requests

from utils.logger import get_logger

log = get_logger("btc")
URL = "https://indodax.com/api/ticker/btcidr"

for _ in range(5):
    resp = requests.get(URL, timeout=10)
    resp.raise_for_status()
    ticker = resp.json()["ticker"]
    log.info(f"BTC price Rp{ticker['last']} server_time={ticker['server_time']}")
    time.sleep(2)