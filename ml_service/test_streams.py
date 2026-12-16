"""
StreamConsumer against a real, throwaway redis-server (skipped if the binary
is not installed): pending-entry recovery after a crash, seq de-duplication
that survives restarts, merge order across the two streams, and recovery
when the streams are wiped.

  cd ml_service && ../.venv/bin/python -m pytest -q test_streams.py
"""
import json
import shutil
import socket
import subprocess
import time

import pytest
import redis

from streams import StreamConsumer

pytestmark = pytest.mark.skipif(shutil.which("redis-server") is None, reason="redis-server not installed")


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def r(tmp_path):
    port = _free_port()
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path)], stdout=subprocess.DEVNULL)
    client = redis.Redis(port=port, decode_responses=True)
    for _ in range(100):
        try:
            client.ping()
            break
        except redis.ConnectionError:
            time.sleep(0.05)
    yield client
    proc.terminate()
    proc.wait(timeout=5)


def add(r, stream, seq, **extra):
    r.xadd(stream, {"data": json.dumps({"type": "trade" if stream == "trades" else "ack", "seq": seq, **extra})})


def drain(consumer, polls=5):
    """Poll until nothing new arrives; commit each batch. Returns handled seqs."""
    out = []
    for _ in range(polls):
        b = consumer.poll()
        out += [(it.stream, it.seq) for it in b.items]
        consumer.commit(b)
    return out


def make(r, **kw):
    return StreamConsumer(r, group="ml", consumer="c1", block_ms=50, **kw)


def test_merge_by_seq_and_dedup(r):
    c = make(r)
    for seq, stream in [(1, "order_events"), (2, "trades"), (3, "order_events"), (4, "trades")]:
        add(r, stream, seq)
    add(r, "trades", 2)                    # engine re-send after a crash
    add(r, "order_events", 3)
    add(r, "trades", 5)
    got = drain(c)
    assert got == [("order_events", 1), ("trades", 2), ("order_events", 3), ("trades", 4), ("trades", 5)]
    # everything, duplicates included, is acknowledged
    assert r.xpending("trades", "ml")["pending"] == 0
    assert r.xpending("order_events", "ml")["pending"] == 0


def test_crash_before_commit_redelivers_pending(r):
    for seq in range(1, 11):
        add(r, "trades", seq)
    c = make(r, count=4)
    b = c.poll()
    assert [it.seq for it in b.items] == [1, 2, 3, 4]
    c.commit(b)
    b = c.poll()                           # 5..8 delivered ...
    assert [it.seq for it in b.items] == [5, 6, 7, 8]
    del c                                  # ... and the process dies before commit

    c2 = make(r, count=4)                  # restart, same consumer name
    assert c2.committed["trades"] == 4
    got = drain(c2)
    assert [s for _, s in got] == [5, 6, 7, 8, 9, 10]   # pending first, then new; nothing lost
    assert r.xpending("trades", "ml")["pending"] == 0


def test_high_water_mark_survives_restart(r):
    for seq in range(1, 6):
        add(r, "trades", seq)
    c = make(r)
    assert [s for _, s in drain(c)] == [1, 2, 3, 4, 5]
    del c
    c2 = make(r)
    add(r, "trades", 4)                    # late duplicate of an already handled event
    add(r, "trades", 6)
    assert [s for _, s in drain(c2)] == [6]


def test_full_batch_holds_back_until_other_stream_catches_up(r):
    # trades has a backlog; order_events seq 3 must come out before trade 4
    for seq in [1, 2, 4, 5, 6, 7]:
        add(r, "trades", seq)
    add(r, "order_events", 3)
    add(r, "order_events", 8)
    c = make(r, count=2)
    got = drain(c, polls=8)
    assert [s for _, s in got] == [1, 2, 3, 4, 5, 6, 7, 8]


def test_streams_wiped_resets_numbering(r):
    for seq in range(1, 4):
        add(r, "trades", seq)
    c = make(r)
    drain(c)
    r.delete("trades", "order_events")     # Redis data lost: new history, seq starts again
    add(r, "trades", 1)
    got = drain(c)
    assert got == [("trades", 1)]


def test_malformed_entries_are_acked_and_skipped(r):
    r.xadd("trades", {"data": "not json"})
    r.xadd("trades", {"other": "field"})
    add(r, "trades", 1)
    c = make(r)
    assert [s for _, s in drain(c)] == [1]
    assert r.xpending("trades", "ml")["pending"] == 0
