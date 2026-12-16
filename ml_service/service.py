"""
ml_service: scores the engine's trades and serves the dashboard.

  Redis streams "trades" + "order_events"   (consumer group ML_GROUP, streams.py)
      -> micro-batched scoring               (Scorer.score_batch: features in seq
                                              order, one forward pass per batch)
      -> per-symbol EMA threshold            (autoencoder.EMAThreshold)
      -> WebSocket broadcast  :WS_PORT       (token + origin checked): trades, and
                                              order book depth rebuilt from the events
                                              (depth.py, at most every DEPTH_INTERVAL_S)
      -> Postgres anomaly log                (db.AnomalyWriter, retried w/ backoff)
  HTTP :HTTP_PORT  /api/anomalies, /healthz, /metrics   (api.py)

Entries are acknowledged only after they have been handled (at-least-once,
README "Delivery guarantees"). SIGTERM/SIGINT: finish and acknowledge the
current batch, close WebSocket clients, flush queued anomaly rows (up to
5 s), exit 0.
"""
import asyncio
import json
import logging
import os
import signal
import time
from urllib.parse import parse_qs, urlparse

import redis
import websockets
from aiohttp import web

import metrics
from api import make_app, token_ok
from artifacts import DEFAULT_DIR, Scorer
from autoencoder import EMAThreshold
from db import AnomalyWriter, Backoff, anomaly_row
from depth import DepthTracker, rebuild_from_streams
from streams import StreamConsumer

logging.basicConfig(level=logging.INFO, format="[ml_service] %(message)s")
log = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
WS_PORT = int(os.getenv("WS_PORT", "8765"))
HTTP_PORT = int(os.getenv("HTTP_PORT", "8080"))
DATABASE_URL = os.getenv("DATABASE_URL")
ARTIFACT_DIR = os.getenv("ARTIFACT_DIR", DEFAULT_DIR)
ML_GROUP = os.getenv("ML_GROUP", "ml_service")
ML_CONSUMER = os.getenv("ML_CONSUMER", "ml-1")
INFER_MAX_BATCH = int(os.getenv("INFER_MAX_BATCH", "256"))
DEPTH_INTERVAL_S = float(os.getenv("DEPTH_INTERVAL_S", "0.25"))
DEPTH_LEVELS = int(os.getenv("DEPTH_LEVELS", "10"))
# Shared secret for WebSocket + /api (empty = open, for local development).
WS_AUTH_TOKEN = os.getenv("WS_AUTH_TOKEN", "")
# Browser origins allowed to connect (WebSocket Origin check + CORS).
ALLOWED_ORIGINS = {o.strip() for o in os.getenv(
    "ALLOWED_ORIGINS", "http://localhost:3000,http://localhost:5173").split(",") if o.strip()}


class State:
    """Shared between the consumer loop, the WebSocket server and the API."""

    def __init__(self, token=WS_AUTH_TOKEN, allowed_origins=ALLOWED_ORIGINS):
        self.token = token
        self.allowed_origins = allowed_origins
        self.writer = None
        self.last_poll = time.monotonic()
        self.clients = set()
        self.depth = DepthTracker(levels=DEPTH_LEVELS)
        self.last_depth_sent = 0.0
        self.depth_rebuilt = False


# ------------------------------------------------------------------ WebSocket

def ws_check(state):
    """websockets process_request hook: refuse bad origins and tokens before
    the upgrade. Clients without an Origin header (scripts, not browsers)
    pass the origin check; the token still applies to them."""

    async def process_request(path, headers):
        origin = headers.get("Origin")
        if origin is not None and origin not in state.allowed_origins:
            metrics.WS_REJECTED.inc()
            return 403, [("Content-Type", "text/plain")], b"origin not allowed\n"
        token = parse_qs(urlparse(path).query).get("token", [None])[0]
        if not token_ok(state.token, token):
            metrics.WS_REJECTED.inc()
            return 401, [("Content-Type", "text/plain")], b"unauthorized\n"
        return None

    return process_request


def ws_handler(state):
    async def handler(websocket):
        state.clients.add(websocket)
        metrics.WS_CLIENTS.set(len(state.clients))
        log.info(f"dashboard client connected ({len(state.clients)} total)")
        try:
            for m in state.depth.all_messages():   # current books, so the ladder isn't empty
                await websocket.send(json.dumps(m))
            async for _ in websocket:   # clients don't send anything we use
                pass
        finally:
            state.clients.discard(websocket)
            metrics.WS_CLIENTS.set(len(state.clients))
            log.info(f"dashboard client disconnected ({len(state.clients)} total)")

    return handler


def broadcast(state, messages):
    """websockets.broadcast() never waits on a slow client: it skips clients
    whose send buffer is full instead of stalling the scoring loop."""
    if not state.clients:
        return
    for m in messages:
        websockets.broadcast(state.clients, json.dumps(m))


# ------------------------------------------------------------------ scoring

def trade_message(trade, mse, threshold, is_anomaly, trained):
    return {
        "type": "trade",
        "seq": trade.get("seq"),
        "symbol": trade["symbol"],
        "price": trade["price"],
        "quantity": trade["quantity"],
        "timestamp": trade["timestamp"],
        "mse": mse,
        "threshold": None if threshold == float("inf") else threshold,
        "is_anomaly": is_anomaly,
        "model_trained": trained,
        "side": trade.get("side"),
        "resting_order_id": trade.get("resting_order_id"),
        "incoming_order_id": trade.get("incoming_order_id"),
        "resting_trader": trade.get("resting_trader"),
        "incoming_trader": trade.get("incoming_trader"),
    }


def handle_batch(state, scorer, thresholds, batch):
    """Score one polled batch and fan the results out. Returns the messages."""
    def on_forward(n, seconds):
        metrics.INFERENCE_SECONDS.observe(seconds)
        metrics.INFERENCE_BATCH_SIZE.observe(n)

    scored = scorer.score_batch([(it.stream, it.msg) for it in batch.items],
                                max_batch=INFER_MAX_BATCH, on_forward=on_forward)
    out = []
    now_ms = time.time() * 1000
    for trade, mse in scored:
        symbol = trade["symbol"]
        is_anomaly, threshold = thresholds[symbol].update_and_check(mse, trade.get("timestamp"))
        out.append(trade_message(trade, mse, threshold, is_anomaly, scorer.trained))
        metrics.TRADES_SCORED.inc()
        metrics.PIPELINE_LATENCY_SECONDS.observe(max(0.0, (now_ms - trade["timestamp"]) / 1000.0))
        if is_anomaly:
            metrics.ANOMALIES.labels(symbol=symbol).inc()
            log.info(f"ANOMALY {symbol} price={trade['price']} mse={mse:.4f} > {threshold:.4f}")
            if state.writer:
                state.writer.submit(anomaly_row(trade, mse, threshold))
    for it in batch.items:   # every event, in seq order
        state.depth.apply(it.msg)
    now = time.monotonic()
    if now - state.last_depth_sent >= DEPTH_INTERVAL_S:
        out.extend(state.depth.take_dirty())
        state.last_depth_sent = now
    broadcast(state, out)
    metrics.DUPLICATES_SKIPPED.inc(sum(len(v) for v in batch.skipped.values()))
    return out


async def consumer_loop(state, scorer, thresholds, stop, r=None):
    loop = asyncio.get_running_loop()
    r = r or redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    backoff = Backoff()
    consumer = None
    while not stop.is_set():
        try:
            if consumer is None:
                consumer = await loop.run_in_executor(
                    None, lambda: StreamConsumer(r, group=ML_GROUP, consumer=ML_CONSUMER))
                log.info(f"consuming 'trades' + 'order_events' as {ML_GROUP}/{ML_CONSUMER} "
                         f"(resuming after seq {consumer.committed})")
                if not state.depth_rebuilt:   # once per process; later reconnects keep the books
                    n, complete = await loop.run_in_executor(
                        None, rebuild_from_streams, state.depth, r, dict(consumer.committed))
                    state.depth_rebuilt = True
                    msg = f"depth: rebuilt books from {n} committed events"
                    if complete:
                        log.info(msg)
                    else:
                        log.warning(msg + "; history is trimmed, so orders resting from before "
                                    "the oldest retained event are missing from the depth view")
            batch = await loop.run_in_executor(None, consumer.poll)
            state.last_poll = time.monotonic()
            handle_batch(state, scorer, thresholds, batch)
            await loop.run_in_executor(None, consumer.commit, batch)
            backoff.reset()
        except redis.RedisError as e:
            # Uncommitted entries stay pending and are redelivered after reconnecting.
            delay = backoff.next_delay()
            log.warning(f"redis error ({e.__class__.__name__}: {e}); retrying in {delay:.1f}s")
            consumer = None
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass


# ------------------------------------------------------------------ main

async def main():
    # Loads model + scaler from ARTIFACT_DIR; logs a loud warning and falls
    # back to random weights if they are missing or stale.
    scorer = Scorer.from_artifacts(ARTIFACT_DIR)

    class DefaultThresholds(dict):
        def __missing__(self, key):
            # EMA_* env vars, see README; calibrated static cutoff covers warm-up
            self[key] = EMAThreshold.from_env(fallback_threshold=scorer.static_cutoff)
            return self[key]

    state = State()
    if not state.token:
        log.warning("WS_AUTH_TOKEN is not set: WebSocket and /api are open to anyone who can reach them")
    state.writer = AnomalyWriter(DATABASE_URL)
    state.writer.start()

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    ws_server = await websockets.serve(ws_handler(state), "0.0.0.0", WS_PORT,
                                       process_request=ws_check(state))
    log.info(f"WebSocket server on :{WS_PORT} (origins {sorted(state.allowed_origins)}, "
             f"token {'required' if state.token else 'NOT required'})")
    runner = web.AppRunner(make_app(state))
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", HTTP_PORT).start()
    log.info(f"HTTP API on :{HTTP_PORT} (/api/anomalies, /healthz, /metrics)")

    await consumer_loop(state, scorer, DefaultThresholds(), stop)

    log.info("shutting down")
    ws_server.close()
    await ws_server.wait_closed()
    await runner.cleanup()
    await state.writer.close()
    log.info("stopped cleanly")


if __name__ == "__main__":
    asyncio.run(main())
