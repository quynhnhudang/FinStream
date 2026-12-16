"""Networked engine throughput through Redis Streams: preload N orders into
a fresh throwaway redis-server, start the engine, and time until every
order is delivered and acknowledged (its events XADDed). Also times the
startup rebuild of the same stream. Polls every 20 ms.

  python engine/bench/bench_streams.py CORPUS.jsonl [runs=3] [port=6393]
"""
import os
import subprocess
import sys
import tempfile
import time

import redis

HERE = os.path.dirname(os.path.abspath(__file__))
ENGINE = os.getenv("ENGINE_BIN", os.path.join(HERE, "..", "build", "engine"))
corpus, runs = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 3
port = int(sys.argv[3]) if len(sys.argv) > 3 else 6393
lines = [l.strip() for l in open(corpus) if l.strip()]
env = dict(os.environ, REDIS_HOST="127.0.0.1", REDIS_PORT=str(port), EVENTS_MAXLEN="0")

for run in range(runs):
    work = tempfile.mkdtemp()
    rs = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no",
                           "--dir", work], stdout=subprocess.DEVNULL)
    r = redis.Redis(port=port)
    while True:
        try:
            r.ping()
            break
        except redis.ConnectionError:
            time.sleep(0.05)
    pipe = r.pipeline(transaction=False)
    for i, l in enumerate(lines):
        pipe.xadd("orders", {"data": l})
        if i % 5000 == 4999:
            pipe.execute()
    pipe.execute()
    last_id = r.xrevrange("orders", count=1)[0][0]

    t0 = time.perf_counter()
    eng = subprocess.Popen([ENGINE], env=env, stderr=subprocess.DEVNULL)
    while True:
        try:
            g = {x["name"]: x for x in r.xinfo_groups("orders")}.get(b"engine")
        except redis.ResponseError:
            g = None
        if g and g["last-delivered-id"] == last_id and g["pending"] == 0:
            break
        time.sleep(0.02)
    dt = time.perf_counter() - t0
    events = r.xlen("trades") + r.xlen("order_events")
    eng.kill()
    eng.wait()

    t1 = time.perf_counter()
    eng = subprocess.Popen([ENGINE], env=env, stderr=subprocess.PIPE, text=True)
    for line in eng.stderr:
        if "recovery:" in line:
            break
    rebuild = time.perf_counter() - t1
    eng.kill()
    eng.wait()
    rs.terminate()
    rs.wait()
    print(f"run {run}: {len(lines)} orders -> {events} events in {dt:.2f}s = {len(lines) / dt / 1e3:.0f}k orders/s "
          f"({events / dt / 1e3:.0f}k events/s); restart rebuild {rebuild:.2f}s "
          f"= {len(lines) / rebuild / 1e3:.0f}k orders/s", flush=True)
