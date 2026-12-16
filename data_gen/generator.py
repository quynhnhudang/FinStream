"""
Appends the simulated order flow (market_sim.OrderFlow) to the Redis stream
"orders" (XADD, field "data" = JSON) for the C++ engine to match: new /
cancel / modify messages from many traders.

The stream is not trimmed by default: the engine rebuilds its order book on
restart by replaying it (README "Delivery guarantees"). ORDERS_MAXLEN > 0
caps it (approximately), at the cost of exact restart recovery. With
INJECT_ANOMALIES on, OrderFlow occasionally emits fat-finger, off-market,
flash-crash, spoofing and wash-trading orders.

Ground truth never goes on the wire. Set LABELS_FILE to write one JSON line
per injected order ({"id","symbol","trader","anomaly","event"}) for offline
scoring of the live pipeline (scripts/live_eval.py).
"""
import os
import time
import random
import json
import logging

import redis
from market_sim import OrderFlow, make_price_model, wire_message, ANOMALY_TYPES

logging.basicConfig(level=logging.INFO, format="[data_gen] %(message)s")
log = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
SYMBOLS = os.getenv("SYMBOLS", "AAPL,MSFT,TSLA").split(",")
TICK_INTERVAL_S = float(os.getenv("TICK_INTERVAL_S", "0.2"))
INJECT_ANOMALIES = os.getenv("INJECT_ANOMALIES", "true").lower() == "true"
ANOMALY_PROB = float(os.getenv("ANOMALY_PROB", "0.005"))
SEED = os.getenv("SEED")
LABELS_FILE = os.getenv("LABELS_FILE")
ORDERS_STREAM = os.getenv("ORDERS_STREAM", "orders")
ORDERS_MAXLEN = int(os.getenv("ORDERS_MAXLEN", "0"))


def main():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    log.info(f"connected to redis at {REDIS_HOST}:{REDIS_PORT}, symbols={SYMBOLS}")

    rng = random.Random(int(SEED) if SEED else None)
    counter = iter(range(1, 1 << 62))
    flows = {
        s: OrderFlow(s, make_price_model(rng), random.Random(rng.randrange(1 << 31)),
                     next_id=lambda: next(counter),
                     anomaly_prob=ANOMALY_PROB if INJECT_ANOMALIES else 0.0,
                     anomaly_types=ANOMALY_TYPES, tick_interval_s=TICK_INTERVAL_S)
        for s in SYMBOLS
    }

    labels = open(LABELS_FILE, "a", buffering=1) if LABELS_FILE else None
    trim = {"maxlen": ORDERS_MAXLEN, "approximate": True} if ORDERS_MAXLEN > 0 else {}
    while True:
        pipe = r.pipeline(transaction=False)   # one round trip per tick
        for symbol in SYMBOLS:
            for m in flows[symbol].step():
                if m.get("anomaly"):
                    if labels:
                        labels.write(json.dumps({k: m[k] for k in
                                                 ("id", "symbol", "trader", "anomaly", "event")}) + "\n")
                    if m["anomaly"] != "flash_crash":
                        log.info(f"injected {m['anomaly']} order: {symbol} {m['side']} "
                                 f"{m['quantity']}@{m['price']:.2f} trader={m['trader']}")
                pipe.xadd(ORDERS_STREAM, {"data": json.dumps(wire_message(m))}, **trim)
        pipe.execute()
        time.sleep(TICK_INTERVAL_S)


if __name__ == "__main__":
    main()
