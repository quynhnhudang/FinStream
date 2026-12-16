"""
Subscribes to Redis "trades" and "order_events", scores each trade with the
autoencoder, flags anomalies via the EMA threshold, and pushes trades out
over WebSocket for the dashboard. Anomalies also get written to Postgres.
Order events (ack/cancel/modify) are not scored; they feed the per-trader
order-level features. Both channels are read on one connection, so they
arrive in the order the engine published them.
"""
import asyncio
import json
import os
import logging

import redis
import websockets

from artifacts import DEFAULT_DIR, Scorer
from autoencoder import EMAThreshold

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
ARTIFACT_DIR = os.getenv("ARTIFACT_DIR", DEFAULT_DIR)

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
            """INSERT INTO anomalies (symbol, price, quantity, mse, threshold, detected_at,
                                      resting_order_id, incoming_order_id,
                                      resting_trader, incoming_trader)
               VALUES ($1, $2, $3, $4, $5, to_timestamp($6 / 1000.0), $7, $8, $9, $10)""",
            trade["symbol"], float(trade["price"]), int(trade["quantity"]),
            mse, threshold, trade["timestamp"],
            trade.get("resting_order_id"), trade.get("incoming_order_id"),
            trade.get("resting_trader"), trade.get("incoming_trader"),
        )


async def redis_consumer_loop(scorer, thresholds, db_pool, loop):
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pubsub = r.pubsub()
    pubsub.subscribe("trades", "order_events")
    log.info(f"subscribed to redis 'trades' + 'order_events' at {REDIS_HOST}:{REDIS_PORT}")

    def blocking_get():
        for message in pubsub.listen():
            if message["type"] == "message":
                return message["channel"], message["data"]

    while True:
        channel, raw = await loop.run_in_executor(None, blocking_get)
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if channel == "order_events":
            scorer.extractor.observe(msg)
            continue
        trade = msg

        symbol = trade["symbol"]
        mse = scorer.score(trade)  # features -> trained scaler -> autoencoder MSE

        ema = thresholds[symbol]
        is_anomaly, threshold = ema.update_and_check(mse, trade.get("timestamp"))

        await broadcast({
            "type": "trade",
            "symbol": symbol,
            "price": trade["price"],
            "quantity": trade["quantity"],
            "timestamp": trade["timestamp"],
            "mse": mse,
            "threshold": None if threshold == float("inf") else threshold,
            "is_anomaly": is_anomaly,
            "model_trained": scorer.trained,
            "side": trade.get("side"),
            "resting_order_id": trade.get("resting_order_id"),
            "incoming_order_id": trade.get("incoming_order_id"),
            "resting_trader": trade.get("resting_trader"),
            "incoming_trader": trade.get("incoming_trader"),
        })

        if is_anomaly:
            log.info(f"ANOMALY {symbol} price={trade['price']} mse={mse:.4f} > {threshold:.4f}")
            await log_anomaly_to_db(db_pool, trade, mse, threshold)


async def main():
    # Loads model + scaler from ARTIFACT_DIR; logs a loud warning and falls
    # back to random weights if they are missing or stale.
    scorer = Scorer.from_artifacts(ARTIFACT_DIR)

    class DefaultThresholds(dict):
        def __missing__(self, key):
            # EMA_* env vars, see README; calibrated static cutoff covers warm-up
            self[key] = EMAThreshold.from_env(fallback_threshold=scorer.static_cutoff)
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

    await redis_consumer_loop(scorer, thresholds, db_pool, loop)


if __name__ == "__main__":
    asyncio.run(main())
