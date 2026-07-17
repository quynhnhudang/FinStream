"""
Walks a jump-diffusion price path and publishes buy/sell orders to Redis
for the C++ engine to match. Occasionally throws in a fat-finger-sized
order so the anomaly detector has something real to catch.
"""
import os
import time
import random
import json
import logging

import redis
from jump_diffusion import MertonJumpDiffusion

logging.basicConfig(level=logging.INFO, format="[data_gen] %(message)s")
log = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
SYMBOLS = os.getenv("SYMBOLS", "AAPL,MSFT,TSLA").split(",")
TICK_INTERVAL_S = float(os.getenv("TICK_INTERVAL_S", "0.2"))
INJECT_ANOMALIES = os.getenv("INJECT_ANOMALIES", "true").lower() == "true"
ANOMALY_PROB = float(os.getenv("ANOMALY_PROB", "0.03"))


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

    models = {
        s: MertonJumpDiffusion(s0=random.uniform(50, 400), mu=0.05, sigma=0.25,
                                jump_intensity=15.0, jump_mean=-0.01, jump_std=0.03,
                                seed=hash(s) & 0xFFFF)
        for s in SYMBOLS
    }

    order_id = 1
    dt = TICK_INTERVAL_S / (252 * 6.5 * 3600)

    while True:
        for symbol in SYMBOLS:
            fair_price = models[symbol].step(dt=dt)

            if INJECT_ANOMALIES and random.random() < ANOMALY_PROB:
                qty = random.randint(5000, 20000)
                price = fair_price * random.choice([0.85, 1.15])
                side = random.choice(["buy", "sell"])
                r.publish("orders", build_order(order_id, symbol, side, price, qty))
                order_id += 1
                log.info(f"injected anomalous order: {symbol} {side} {qty}@{price:.2f}")
                continue

            spread = max(fair_price * 0.0005, 0.01)
            bid = round(fair_price - spread, 2)
            ask = round(fair_price + spread, 2)
            maker_qty = random.randint(10, 100)
            taker_qty = random.randint(1, maker_qty)

            # rest one side, then cross it with a taker order -- two-sided
            # quotes that never cross would just sit on the book forever.
            if random.random() < 0.5:
                r.publish("orders", build_order(order_id, symbol, "sell", ask, maker_qty))
                order_id += 1
                r.publish("orders", build_order(order_id, symbol, "buy", ask, taker_qty))
                order_id += 1
            else:
                r.publish("orders", build_order(order_id, symbol, "buy", bid, maker_qty))
                order_id += 1
                r.publish("orders", build_order(order_id, symbol, "sell", bid, taker_qty))
                order_id += 1

        time.sleep(TICK_INTERVAL_S)


if __name__ == "__main__":
    main()
