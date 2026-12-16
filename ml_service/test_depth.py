"""Depth rebuilt from engine events == the reference engine's own book."""
import json
import shutil

import pytest

from dataset import market_sim
from depth import DepthBook, DepthTracker, rebuild_from_streams


def reference_levels(book):
    """ReferenceBook -> ({px: qty} bids, {px: qty} asks), open entries only."""
    out = ({}, {})
    for side in (0, 1):
        for px, entries in book.levels[side].items():
            q = sum(e[1] for e in entries if e[1] > 0)
            if q:
                out[side][px] = q
    return out


def test_depth_matches_reference_book_throughout_a_run():
    _, orders = market_sim.simulate(n_symbols=2, n_ticks=800, seed=13, anomaly_prob=0.03, return_orders=True)
    engine = market_sim.MatchingEngine()
    books = {}
    checked = 0
    for i, m in enumerate(orders):
        if "price" in m:   # returned orders are wire-formatted ("150.25")
            m = dict(m, price=float(m["price"]))
        for ev in engine.process(m, m.get("ts", i)):
            books.setdefault(ev["symbol"], DepthBook()).apply(ev)
        if i % 25 == 0:   # compare full books periodically (cheap enough, covers all event kinds)
            for sym, ref in engine.books.items():
                got = books.get(sym, DepthBook()).levels
                assert (got[0], got[1]) == reference_levels(ref), f"mismatch at order {i} ({sym})"
                checked += 1
    assert checked > 50


def test_snapshot_order_and_tracker_dirty_set():
    t = DepthTracker(levels=2)
    for ev in [
        {"type": "ack", "seq": 1, "id": 1, "symbol": "X", "side": "buy", "price": 10.00, "quantity": 5},
        {"type": "ack", "seq": 2, "id": 2, "symbol": "X", "side": "buy", "price": 10.01, "quantity": 3},
        {"type": "ack", "seq": 3, "id": 3, "symbol": "X", "side": "buy", "price": 9.99, "quantity": 1},
        {"type": "ack", "seq": 4, "id": 4, "symbol": "X", "side": "sell", "price": 10.05, "quantity": 7},
        {"type": "modify", "seq": 5, "id": 4, "symbol": "X", "side": "sell", "price": 10.04, "quantity": 6},
        {"type": "ack", "seq": 6, "id": 5, "symbol": "X", "side": "sell", "price": 10.01, "quantity": 4},
        {"type": "trade", "seq": 7, "symbol": "X", "price": 10.01, "quantity": 3,
         "resting_order_id": 2, "incoming_order_id": 5},
    ]:
        t.apply(ev)
    msgs = t.take_dirty()
    assert msgs == [{"type": "depth", "symbol": "X", "seq": 7,
                     "bids": [[10.0, 5], [9.99, 1]], "asks": [[10.01, 1], [10.04, 6]]}]
    assert t.take_dirty() == []


def _engine_events(seed=5, n_ticks=300):
    _, orders = market_sim.simulate(n_symbols=2, n_ticks=n_ticks, seed=seed, anomaly_prob=0.03, return_orders=True)
    engine = market_sim.MatchingEngine()
    out = []
    for i, m in enumerate(orders):
        if "price" in m:
            m = dict(m, price=float(m["price"]))
        for ev in engine.process(m, m.get("ts", i)):
            out.append(dict(ev, seq=len(out) + 1))
    return out


@pytest.mark.skipif(shutil.which("redis-server") is None, reason="redis-server not installed")
def test_rebuild_from_streams_restores_books_up_to_the_high_water_mark(tmp_path):
    import socket
    import subprocess
    import time

    import redis
    with socket.socket() as sk:
        sk.bind(("127.0.0.1", 0))
        port = sk.getsockname()[1]
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no",
                             "--dir", str(tmp_path)], stdout=subprocess.DEVNULL)
    try:
        r = redis.Redis(port=port, decode_responses=True)
        for _ in range(100):
            try:
                r.ping()
                break
            except redis.ConnectionError:
                time.sleep(0.05)
        events = _engine_events()
        for ev in events:
            r.xadd("trades" if ev["type"] == "trade" else "order_events", {"data": json.dumps(ev)})
        cut = len(events) * 2 // 3   # what a restarted consumer had committed
        upto = {s: max([e["seq"] for e in events[:cut] if (e["type"] == "trade") == (s == "trades")] or [0])
                for s in ("trades", "order_events")}

        expected = DepthTracker()
        for ev in events[:cut]:
            expected.apply(ev)
        got = DepthTracker()
        n, complete = rebuild_from_streams(got, r, upto, chunk=97)   # small chunks: exercise paging
        assert (n, complete) == (cut, True)
        assert got.all_messages() == expected.all_messages()
        assert any(m["bids"] and m["asks"] for m in got.all_messages())

        # trimmed history is detected
        r.xtrim("order_events", maxlen=10)
        n2, complete2 = rebuild_from_streams(DepthTracker(), r, upto)
        assert not complete2 and n2 < cut
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def test_crossed_book_is_held_until_its_trades_arrive():
    t = DepthTracker()
    t.apply({"type": "ack", "seq": 1, "id": 1, "symbol": "X", "side": "sell", "price": 10.00, "quantity": 5})
    assert [m["asks"] for m in t.take_dirty()] == [[[10.0, 5]]]
    # aggressive buy: its ack arrives (order_events) before its trade (trades)
    t.apply({"type": "ack", "seq": 2, "id": 2, "symbol": "X", "side": "buy", "price": 10.02, "quantity": 8})
    assert t.books["X"].crossed()
    assert t.take_dirty() == [] and t.all_messages() == []
    t.apply({"type": "trade", "seq": 3, "symbol": "X", "price": 10.00, "quantity": 5,
             "resting_order_id": 1, "incoming_order_id": 2})
    assert t.take_dirty() == [{"type": "depth", "symbol": "X", "seq": 3, "bids": [[10.02, 3]], "asks": []}]
    assert t.take_dirty() == []


def test_book_crossed_for_too_long_is_sent_anyway():
    t = DepthTracker()
    t.MAX_HOLD = 3
    t.apply({"type": "ack", "seq": 1, "id": 1, "symbol": "X", "side": "sell", "price": 10.00, "quantity": 5})
    t.apply({"type": "ack", "seq": 2, "id": 2, "symbol": "X", "side": "buy", "price": 10.02, "quantity": 8})
    assert [t.take_dirty() for _ in range(3)] == [[], [], []]
    sent = t.take_dirty()
    assert sent and sent[0]["bids"] == [[10.02, 8]] and sent[0]["asks"] == [[10.0, 5]]
    assert t.take_dirty() == []
