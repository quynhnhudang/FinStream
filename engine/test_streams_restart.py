"""
Crash/restart test for the engine's Redis Streams delivery (needs
redis-server on PATH; builds engine + replay with CMake like
test_differential.py).

Scenario:
  1. orders are XADDed; the engine runs with ENGINE_FAULT_EXIT_BEFORE_ACK so
     it dies after writing some events but before acknowledging the input
     that produced them (the worst moment);
  2. more orders arrive while it is down;
  3. the engine restarts: it rebuilds its book from the acknowledged input,
     reprocesses the pending input, then consumes the rest;
  4. a second, clean restart must emit nothing new.

Checks: no input left pending; the crash window really produced duplicates;
every duplicate is identical to the original (same seq, same timestamp);
and the de-duplicated trades + order_events equal, event for event
(timestamps aside), what the offline replay tool produces for the same
orders in one uninterrupted run.

  .venv/bin/python -m pytest -q engine/test_streams_restart.py
  ENGINE_BIN=... REPLAY_BIN=... pytest ...   # use prebuilt (e.g. sanitized) binaries
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import time

import pytest
import redis

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "data_gen"))
import market_sim  # noqa: E402
from test_differential import _cmake  # noqa: E402

pytestmark = pytest.mark.skipif(shutil.which("redis-server") is None, reason="redis-server not installed")


@pytest.fixture(scope="module")
def binaries():
    if os.getenv("ENGINE_BIN") and os.getenv("REPLAY_BIN"):   # e.g. sanitizer builds
        return os.environ["ENGINE_BIN"], os.environ["REPLAY_BIN"]
    build = os.path.join(HERE, "build")
    if not os.path.exists(os.path.join(build, "CMakeCache.txt")):
        subprocess.run([_cmake(), "-S", HERE, "-B", build, "-DCMAKE_BUILD_TYPE=Release"],
                       check=True, capture_output=True)
    subprocess.run([_cmake(), "--build", build, "--target", "engine", "replay", "-j", "4"],
                   check=True, capture_output=True)
    return os.path.join(build, "engine"), os.path.join(build, "replay")


@pytest.fixture
def redis_port(tmp_path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path)], stdout=subprocess.DEVNULL)
    r = redis.Redis(port=port)
    for _ in range(100):
        try:
            r.ping()
            break
        except redis.ConnectionError:
            time.sleep(0.05)
    yield port
    proc.terminate()
    proc.wait(timeout=5)


def start_engine(engine_bin, port, log_path, **env):
    # EVENTS_MAXLEN=0: keep every event so the test can check them all
    e = dict(os.environ, REDIS_HOST="127.0.0.1", REDIS_PORT=str(port), EVENTS_MAXLEN="0", METRICS_PORT="0")
    e.update(env)
    return subprocess.Popen([engine_bin], env=e, stderr=open(log_path, "w"))


def wait_caught_up(r, timeout=30):
    """Until every orders entry is delivered to the group and acknowledged."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        last = r.xrevrange("orders", count=1)
        info = {g["name"].decode(): g for g in r.xinfo_groups("orders")}
        g = info.get("engine")
        if g and last and g["last-delivered-id"] == last[0][0] and g["pending"] == 0:
            return
        time.sleep(0.05)
    raise AssertionError("engine did not catch up")


def events(r, stream):
    return [json.loads(f[b"data"]) for _, f in r.xrange(stream)]


def test_crash_between_publish_and_ack_then_restart(binaries, redis_port, tmp_path):
    engine_bin, replay_bin = binaries
    r = redis.Redis(port=redis_port)
    _, orders = market_sim.simulate(n_symbols=3, n_ticks=600, seed=4, anomaly_prob=0.02, return_orders=True)
    # No "ts" (like the live generator): the engine's clock is then the input
    # entry id, which is what makes re-sent events identical to the originals.
    lines = [json.dumps({k: v for k, v in o.items() if k != "ts"}) for o in orders]
    first, second = lines[: len(lines) // 2], lines[len(lines) // 2:]

    pipe = r.pipeline(transaction=False)
    for line in first:
        pipe.xadd("orders", {"data": line})
    pipe.execute()

    # 1. crash after writing the events for input #N, before acknowledging it
    crash_at = len(first) // 3
    p = start_engine(engine_bin, redis_port, tmp_path / "e1.log", ENGINE_FAULT_EXIT_BEFORE_ACK=str(crash_at))
    assert p.wait(timeout=30) == 3, (tmp_path / "e1.log").read_text()
    pending = r.xpending("orders", "engine")["pending"]
    assert pending > 0, "fault injection left nothing pending"

    # 2. more input while the engine is down
    pipe = r.pipeline(transaction=False)
    for line in second:
        pipe.xadd("orders", {"data": line})
    pipe.execute()

    # 3. restart: recovery + catch up
    p = start_engine(engine_bin, redis_port, tmp_path / "e2.log")
    try:
        wait_caught_up(r)
        time.sleep(0.3)   # let the publisher's last flush land
    finally:
        p.kill()
        p.wait()
    log2 = (tmp_path / "e2.log").read_text()
    assert f"reprocessed {pending} pending" in log2, log2

    # 4. clean restart with nothing pending: rebuild only, no new events
    n_before = r.xlen("trades") + r.xlen("order_events")
    p = start_engine(engine_bin, redis_port, tmp_path / "e3.log")
    try:
        time.sleep(1.0)
    finally:
        p.kill()
        p.wait()
    assert "reprocessed 0 pending" in (tmp_path / "e3.log").read_text()
    assert r.xlen("trades") + r.xlen("order_events") == n_before

    # duplicates exist, and each is identical to its original
    got = events(r, "trades") + events(r, "order_events")
    by_seq = {}
    dups = 0
    for ev in got:
        if ev["seq"] in by_seq:
            assert by_seq[ev["seq"]] == ev, "a re-sent event differs from the original"
            dups += 1
        by_seq[ev["seq"]] = ev
    assert dups > 0, "crash window produced no duplicates; test did not exercise it"

    # de-duplicated output == one uninterrupted offline run
    proc = subprocess.run([replay_bin], input="\n".join(lines) + "\n", capture_output=True,
                          text=True, check=True)
    expected = [json.loads(l) for l in proc.stdout.splitlines()]
    # (timestamps differ: replay uses the line number as its clock)
    strip = lambda ev: {k: v for k, v in ev.items() if k != "timestamp"}  # noqa: E731
    assert [strip(by_seq[s]) for s in sorted(by_seq)] == [strip(e) for e in expected]
    assert sorted(by_seq) == list(range(1, len(expected) + 1))   # no gaps


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_sigterm_drains_and_metrics(binaries, redis_port, tmp_path):
    """SIGTERM mid-stream: exit 0, nothing left pending, and what was read
    is fully published; /healthz and /metrics report sensible values."""
    import signal
    import urllib.request

    engine_bin, _ = binaries
    r = redis.Redis(port=redis_port)
    _, orders = market_sim.simulate(n_symbols=3, n_ticks=3000, seed=9, anomaly_prob=0.01, return_orders=True)
    # 10 copies: a backlog big enough that SIGTERM lands mid-stream (the
    # repeats are rejected as duplicate ids, which still produces events)
    pipe = r.pipeline(transaction=False)
    for i, o in enumerate(orders * 10):
        pipe.xadd("orders", {"data": json.dumps(o)})
        if i % 10000 == 0:
            pipe.execute()
    pipe.execute()
    last_id = r.xrevrange("orders", count=1)[0][0]

    mport = _free_port()
    p = start_engine(engine_bin, redis_port, tmp_path / "e.log", METRICS_PORT=str(mport))
    base = f"http://127.0.0.1:{mport}"
    deadline = time.time() + 15
    while True:
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=1) as resp:
                assert resp.status == 200
                break
        except OSError:
            assert time.time() < deadline, "healthz never became ready"
            time.sleep(0.05)
    body = urllib.request.urlopen(base + "/metrics", timeout=1).read().decode()
    assert "# TYPE engine_orders_total counter" in body
    p.send_signal(signal.SIGTERM)
    assert p.wait(timeout=15) == 0, (tmp_path / "e.log").read_text()
    log = (tmp_path / "e.log").read_text()
    assert "stopped cleanly" in log

    g = {x["name"].decode(): x for x in r.xinfo_groups("orders")}["engine"]
    assert g["last-delivered-id"] != last_id, "engine finished before SIGTERM; test did not stop it mid-stream"
    assert g["pending"] == 0                       # everything read was acknowledged
    # every acknowledged input's events are in the streams: seq has no gaps
    seqs = sorted({json.loads(f[b"data"])["seq"] for s in ("trades", "order_events") for _, f in r.xrange(s)})
    assert seqs == list(range(1, len(seqs) + 1))
    # restart continues exactly where it stopped
    p = start_engine(engine_bin, redis_port, tmp_path / "e2.log", METRICS_PORT="0")
    try:
        wait_caught_up(r)
        time.sleep(0.3)
    finally:
        p.send_signal(signal.SIGTERM)
        assert p.wait(timeout=15) == 0
    seqs = sorted(json.loads(f[b"data"])["seq"] for s in ("trades", "order_events") for _, f in r.xrange(s))
    assert seqs == list(range(1, len(seqs) + 1))   # no gaps, no duplicates
