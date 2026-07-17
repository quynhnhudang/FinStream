"""
Subscribes to Redis "trades", scores each one with the autoencoder, flags
anomalies via the EMA threshold, and pushes everything out over WebSocket
for the dashboard. Anomalies also get written to Postgres.
"""
import asyncio
import json
import os
import logging

import redis
import torch
import websockets

from autoencoder import TradeAutoencoder, EMAThreshold, INPUT_FEATURES
from features import FeatureExtractor

try:
    import asyncpg
except ImportError:
    asyncpg = None

logging.basicConfig(level=logging.INFO, format="[ml_service] %(message)s")
log = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
WS_PORT = int(os.getenv("WS_PORT", "8765"))
DATABASE_URL = os.getenv("DATABASE_URL")

CONNECTED_CLIENTS = set()


async def broadcast(message):
    if not CONNECTED_CLIENTS:
        return
    payload = json.dumps(message)
    stale = []
    for ws in CONNECTED_CLIENTS:
        try:
            await ws.send(payload)
        except websockets.ConnectionClosed:
            stale.append(ws)
    for ws in stale:
        CONNECTED_CLIENTS.discard(ws)


async def ws_handler(websocket):
    CONNECTED_CLIENTS.add(websocket)
    log.info(f"dashboard client connected ({len(CONNECTED_CLIENTS)} total)")
    try:
        async for _ in websocket:
            pass
    finally:
        CONNECTED_CLIENTS.discard(websocket)
        log.info(f"dashboard client disconnected ({len(CONNECTED_CLIENTS)} total)")


async def log_anomaly_to_db(pool, trade, mse, threshold):
    if pool is None:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO anomalies (symbol, price, quantity, mse, threshold, detected_at)
               VALUES ($1, $2, $3, $4, $5, to_timestamp($6 / 1000.0))""",
            trade["symbol"], float(trade["price"]), int(trade["quantity"]),
            mse, threshold, trade["timestamp"],
        )


async def redis_consumer_loop(model, extractor, thresholds, db_pool, loop):
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pubsub = r.pubsub()
    pubsub.subscribe("trades")
    log.info(f"subscribed to redis 'trades' channel at {REDIS_HOST}:{REDIS_PORT}")

    def blocking_get():
        for message in pubsub.listen():
            if message["type"] == "message":
                return message["data"]

    while True:
        raw = await loop.run_in_executor(None, blocking_get)
        try:
            trade = json.loads(raw)
        except json.JSONDecodeError:
            continue

        symbol = trade["symbol"]
        vec = extractor.extract(trade)
        x = torch.tensor(vec, dtype=torch.float32).unsqueeze(0)

        with torch.no_grad():
            mse = model.reconstruction_error(x).item()

        ema = thresholds[symbol]
        is_anomaly, threshold = ema.update_and_check(mse)

        await broadcast({
            "type": "trade",
            "symbol": symbol,
            "price": trade["price"],
            "quantity": trade["quantity"],
            "timestamp": trade["timestamp"],
            "mse": mse,
            "threshold": None if threshold == float("inf") else threshold,
            "is_anomaly": is_anomaly,
        })

        if is_anomaly:
            log.info(f"ANOMALY {symbol} price={trade['price']} mse={mse:.4f} > {threshold:.4f}")
            await log_anomaly_to_db(db_pool, trade, mse, threshold)


async def main():
    # NOTE: random init -- for real use, train on historical trades first
    # and load the weights here instead.
    model = TradeAutoencoder(INPUT_FEATURES)
    model.eval()
    extractor = FeatureExtractor()

    class DefaultThresholds(dict):
        def __missing__(self, key):
            self[key] = EMAThreshold(alpha=0.05, warmup=30)
            return self[key]

    thresholds = DefaultThresholds()

    db_pool = None
    if DATABASE_URL and asyncpg is not None:
        try:
            db_pool = await asyncpg.create_pool(DATABASE_URL)
            log.info("connected to Postgres for anomaly logging")
        except Exception as e:
            log.warning(f"could not connect to Postgres ({e}); anomalies will not be persisted")

    loop = asyncio.get_event_loop()
    await websockets.serve(ws_handler, "0.0.0.0", WS_PORT)
    log.info(f"WebSocket server listening on :{WS_PORT}")

    await redis_consumer_loop(model, extractor, thresholds, db_pool, loop)


if __name__ == "__main__":
    asyncio.run(main())
