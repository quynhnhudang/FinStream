"""
Publishes the simulated order flow (market_sim.OrderFlow) to Redis for the
C++ engine to match. With INJECT_ANOMALIES on, OrderFlow occasionally emits
fat-finger, off-market and flash-crash orders so the detector has something
real to catch.
"""
import os
import time
import random
import json
import logging

import redis
from market_sim import OrderFlow, make_price_model, ANOMALY_TYPES

logging.basicConfig(level=logging.INFO, format="[data_gen] %(message)s")
log = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
SYMBOLS = os.getenv("SYMBOLS", "AAPL,MSFT,TSLA").split(",")
TICK_INTERVAL_S = float(os.getenv("TICK_INTERVAL_S", "0.2"))
INJECT_ANOMALIES = os.getenv("INJECT_ANOMALIES", "true").lower() == "true"
ANOMALY_PROB = float(os.getenv("ANOMALY_PROB", "0.005"))
SEED = os.getenv("SEED")


def build_order(order_id, symbol, side, price, quantity):
    return json.dumps({
        "id": order_id,
        "symbol": symbol,
        "side": side,
        "price": f"{price:.2f}",
        "quantity": quantity,
    })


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

    while True:
        for symbol in SYMBOLS:
            for m in flows[symbol].step():
                if m["type"] == "cancel":
                    # The engine does not support cancels yet, and its parser
                    # would treat this as a new order -- don't send it.
                    continue
                r.publish("orders", build_order(m["id"], symbol, m["side"],
                                                m["price"], m["quantity"]))
                if m["anomaly"] and m["anomaly"] != "flash_crash":
                    log.info(f"injected {m['anomaly']} order: {symbol} {m['side']} "
                             f"{m['quantity']}@{m['price']:.2f}")
        time.sleep(TICK_INTERVAL_S)


if __name__ == "__main__":
    main()
