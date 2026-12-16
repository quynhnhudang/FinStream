"""
HTTP API, WebSocket auth and Postgres writer tests.

Pure tests (query builder, auth, CORS, WebSocket token/origin) always run.
The Postgres tests start a throwaway server with initdb/pg_ctl on a free
port (skipped if those binaries are not installed); one of them starts the
writer BEFORE Postgres is up to check connect retry with backoff.

  cd ml_service && ../.venv/bin/python -m pytest -q test_api.py
"""
import asyncio
import os
import shutil
import socket
import subprocess
import tempfile
import time
from datetime import datetime, timedelta, timezone

import pytest
import websockets
from aiohttp.test_utils import TestClient, TestServer

import db
from api import make_app
from service import State, ws_check, ws_handler

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# ------------------------------------------------------------ query builder

def test_query_builder_filters_and_limit():
    sql, args, limit = db.build_anomaly_query({"symbol": "aapl, MSFT", "min_mse": "2.5", "limit": "10",
                                               "since": "2026-01-01T00:00:00Z", "until": "1767225600000",
                                               "trader": "7"})
    assert "symbol = ANY($1::text[])" in sql and args[0] == ["AAPL", "MSFT"]
    assert "detected_at >= $2" in sql and args[1] == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert "detected_at < $3" in sql and args[2] == datetime.fromtimestamp(1767225600, tz=timezone.utc)
    assert "mse >= $4" in sql and args[3] == 2.5
    assert "resting_trader = $5 OR incoming_trader = $5" in sql and args[4] == 7
    assert sql.endswith("ORDER BY detected_at DESC, id DESC LIMIT $6") and args[5] == 11 and limit == 10


@pytest.mark.parametrize("params, msg", [
    ({"limit": "0"}, "limit"), ({"limit": "501"}, "limit"), ({"limit": "x"}, "limit"),
    ({"since": "yesterday"}, "since"), ({"min_mse": "high"}, "min_mse"),
    ({"symbol": "AAPL;DROP"}, "symbol"), ({"cursor": "!!!"}, "cursor"), ({"trader": "1.5"}, "trader"),
])
def test_query_builder_rejects_bad_input(params, msg):
    with pytest.raises(ValueError, match=msg):
        db.build_anomaly_query(params)


def test_cursor_round_trip():
    ts = datetime(2026, 3, 4, 5, 6, 7, 123000, tzinfo=timezone.utc)
    assert db.decode_cursor(db.encode_cursor(ts, 42)) == (ts, 42)


# ------------------------------------------------------------ HTTP auth / CORS

def run(coro):
    return asyncio.run(coro)


async def _client(state):
    client = TestClient(TestServer(make_app(state)))
    await client.start_server()
    return client


def test_api_requires_token_and_sets_cors():
    async def go():
        state = State(token="s3cret", allowed_origins={"http://localhost:3000"})
        c = await _client(state)
        try:
            r = await c.get("/api/anomalies")
            assert r.status == 401
            r = await c.get("/api/anomalies", headers={"Authorization": "Bearer wrong"})
            assert r.status == 401
            # right token, but no database configured -> 503 (auth passed)
            r = await c.get("/api/anomalies", headers={"Authorization": "Bearer s3cret",
                                                       "Origin": "http://localhost:3000"})
            assert r.status == 503
            assert r.headers["Access-Control-Allow-Origin"] == "http://localhost:3000"
            r = await c.get("/api/anomalies?token=s3cret", headers={"Origin": "http://evil.example"})
            assert r.status == 503 and "Access-Control-Allow-Origin" not in r.headers
            r = await c.options("/api/anomalies", headers={"Origin": "http://localhost:3000"})
            assert r.status == 204 and "Authorization" in r.headers["Access-Control-Allow-Headers"]
            # health + metrics are open
            assert (await c.get("/healthz")).status == 200
            body = await (await c.get("/metrics")).text()
            assert "ml_inference_seconds_bucket" in body
        finally:
            await c.close()
    run(go())


def test_healthz_fails_when_consumer_stalls():
    async def go():
        state = State(token="")
        state.last_poll = time.monotonic() - 60
        c = await _client(state)
        try:
            r = await c.get("/healthz")
            assert r.status == 503
        finally:
            await c.close()
    run(go())


# ------------------------------------------------------------ WebSocket auth

def test_websocket_token_and_origin():
    async def go():
        state = State(token="tok", allowed_origins={"http://localhost:3000"})
        port = _free_port()
        server = await websockets.serve(ws_handler(state), "127.0.0.1", port, process_request=ws_check(state))
        base = f"ws://127.0.0.1:{port}/"
        try:
            async def status(url, origin=None):
                try:
                    async with websockets.connect(url, origin=origin):
                        return 101
                except websockets.InvalidStatusCode as e:
                    return e.status_code
            assert await status(base) == 401
            assert await status(base + "?token=nope") == 401
            assert await status(base + "?token=tok") == 101                       # script, no Origin
            assert await status(base + "?token=tok", "http://localhost:3000") == 101
            assert await status(base + "?token=tok", "http://evil.example") == 403
        finally:
            server.close()
            await server.wait_closed()
    run(go())


# ------------------------------------------------------------ Postgres

needs_pg = pytest.mark.skipif(shutil.which("initdb") is None or shutil.which("pg_ctl") is None,
                              reason="Postgres binaries not installed")


class TempPostgres:
    def __init__(self, tmp_path):
        self.dir = str(tmp_path / "pg")
        self.sock = tempfile.mkdtemp(prefix="pgs")   # short: Unix socket paths are length-limited
        self.port = _free_port()
        self.dsn = f"postgresql://finstream@127.0.0.1:{self.port}/postgres"
        subprocess.run(["initdb", "-D", self.dir, "-U", "finstream", "--auth=trust"], check=True,
                       capture_output=True)

    def start(self):
        subprocess.run(["pg_ctl", "-D", self.dir, "-o", f"-p {self.port} -k {self.sock} "
                        "-c listen_addresses=127.0.0.1", "-l", self.dir + "/log", "start", "-w"],
                       check=True, capture_output=True)
        subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(self.port), "-U", "finstream", "-d", "postgres",
                        "-q", "-f", os.path.join(ROOT, "db", "init.sql")], check=True, capture_output=True)

    def stop(self):
        subprocess.run(["pg_ctl", "-D", self.dir, "stop", "-m", "immediate"], capture_output=True)
        shutil.rmtree(self.sock, ignore_errors=True)


def trade(seq, symbol="AAPL", ts_ms=1_767_225_600_000, trader=7):
    return {"symbol": symbol, "price": 100.0 + seq, "quantity": 10, "timestamp": ts_ms + seq * 1000,
            "resting_order_id": seq, "incoming_order_id": seq + 1000, "resting_trader": trader,
            "incoming_trader": 99, "seq": seq}


@needs_pg
def test_writer_retries_until_postgres_starts_then_api_pages(tmp_path):
    pg = TempPostgres(tmp_path)

    async def go():
        writer = db.AnomalyWriter(pg.dsn, backoff=(0.05, 0.5))   # fast backoff for the test
        writer.start()
        for s in range(1, 26):
            writer.submit(db.anomaly_row(trade(s, "AAPL" if s % 2 else "MSFT", trader=7 if s < 20 else 8), 3.0 + s, 2.0))
        writer.submit(db.anomaly_row(trade(5, "AAPL"), 8.0, 2.0))   # duplicate (same seq + time)
        await asyncio.sleep(0.5)            # Postgres is not running: writer is retrying
        assert writer.pool is None and writer.backlog() == 26
        await asyncio.get_running_loop().run_in_executor(None, pg.start)
        for _ in range(100):
            if writer.pool is not None and writer.backlog() == 0:
                break
            await asyncio.sleep(0.05)
        assert writer.backlog() == 0

        state = State(token="")
        state.writer = writer
        c = await _client(state)
        try:
            seen, cursor, pages = [], None, 0
            while True:
                q = "/api/anomalies?limit=10" + (f"&cursor={cursor}" if cursor else "")
                body = await (await c.get(q)).json()
                seen += [it["seq"] for it in body["items"]]
                pages += 1
                cursor = body["next_cursor"]
                if not cursor:
                    break
            assert seen == list(range(25, 0, -1))        # newest first, each row once (dup ignored)
            assert pages == 3
            body = await (await c.get("/api/anomalies?symbol=msft&min_mse=10")).json()
            assert [it["seq"] for it in body["items"]] == [24, 22, 20, 18, 16, 14, 12, 10, 8]
            since = datetime.fromtimestamp((1_767_225_600_000 + 20_000) / 1000, tz=timezone.utc)
            body = await (await c.get("/api/anomalies", params={"since": since.isoformat(), "trader": "8"})).json()
            assert [it["seq"] for it in body["items"]] == [25, 24, 23, 22, 21, 20]
            r = await c.get("/api/anomalies?limit=1000")
            assert r.status == 400 and "limit" in (await r.json())["error"]
        finally:
            await c.close()
            await writer.close()

    try:
        run(go())
    finally:
        pg.stop()
