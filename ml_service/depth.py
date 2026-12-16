"""
Order book depth per symbol, rebuilt from the engine's event stream, for
the dashboard's depth view.

The engine publishes every state change (README "Wire format"), so the
book can be reconstructed exactly, without a separate snapshot feed:

  ack             new order rests with its full quantity (trades follow)
  trade           reduces both the resting and the incoming order
  cancel          removes the order
  modify          moves the order to its new price / new open quantity
                  (any trades it causes follow)
  reject          pool_exhausted after an ack: the remainder never rested

Prices are kept in integer cents. test_depth.py checks the result against
the reference matching engine's own book.

The books live in memory. On startup, rebuild_from_streams() replays the
events ml_service already committed (seq <= its high-water mark) from
Redis, so orders resting since before a restart still show up.
"""
import json
import logging
from collections import defaultdict

log = logging.getLogger("ml_service")

BUY, SELL = 0, 1


def _cents(price):
    return int(round(float(price) * 100))


class DepthBook:
    def __init__(self):
        self.orders = {}                       # id -> [side, price_cents, open_qty]
        self.levels = ({}, {})                 # side -> {price_cents: total qty}

    def _add(self, side, px, qty):
        lv = self.levels[side]
        lv[px] = lv.get(px, 0) + qty

    def _sub(self, side, px, qty):
        lv = self.levels[side]
        left = lv.get(px, 0) - qty
        if left > 0:
            lv[px] = left
        else:
            lv.pop(px, None)

    def _reduce(self, oid, qty):
        o = self.orders.get(oid)
        if o is None:
            return
        q = min(qty, o[2])
        o[2] -= q
        self._sub(o[0], o[1], q)
        if o[2] <= 0:
            del self.orders[oid]

    def _remove(self, oid):
        o = self.orders.pop(oid, None)
        if o is not None:
            self._sub(o[0], o[1], o[2])

    def apply(self, ev):
        kind = ev.get("type")
        if kind == "ack":
            side = BUY if ev["side"] == "buy" else SELL
            px, qty = _cents(ev["price"]), int(ev["quantity"])
            self.orders[ev["id"]] = [side, px, qty]
            self._add(side, px, qty)
        elif kind == "trade":
            q = int(ev["quantity"])
            self._reduce(ev.get("resting_order_id"), q)
            self._reduce(ev.get("incoming_order_id"), q)
        elif kind == "cancel":
            self._remove(ev["id"])
        elif kind == "modify":
            o = self.orders.get(ev["id"])
            if o is not None:
                self._sub(o[0], o[1], o[2])
                o[1], o[2] = _cents(ev["price"]), int(ev["quantity"])
                if o[2] > 0:
                    self._add(o[0], o[1], o[2])
                else:
                    del self.orders[ev["id"]]
        elif kind == "reject" and ev.get("reason") == "pool_exhausted":
            self._remove(ev.get("id"))

    def crossed(self):
        """Best bid >= best ask. The engine never leaves a book crossed, but
        an ack (full quantity) can be read before the trades that follow it,
        because they are on another stream (see DepthTracker.take_dirty)."""
        bids, asks = self.levels
        return bool(bids and asks and max(bids) >= min(asks))

    def snapshot(self, n=10):
        """Top n levels: bids high->low, asks low->high, as [price, qty]."""
        bids = sorted(self.levels[BUY].items(), key=lambda kv: -kv[0])[:n]
        asks = sorted(self.levels[SELL].items())[:n]
        return ([[px / 100, q] for px, q in bids], [[px / 100, q] for px, q in asks])


class DepthTracker:
    """All symbols; remembers which changed since the last snapshot."""

    MAX_HOLD = 20   # take_dirty calls a crossed book is held back (~5 s at 0.25 s)

    def __init__(self, levels=10):
        self.books = defaultdict(DepthBook)
        self.levels = levels
        self.dirty = set()
        self.last_seq = {}
        self.held = defaultdict(int)   # symbol -> consecutive calls held back while crossed

    def apply(self, ev):
        sym = ev.get("symbol")
        if sym is None:
            return
        self.books[sym].apply(ev)
        self.dirty.add(sym)
        if isinstance(ev.get("seq"), int):
            self.last_seq[sym] = ev["seq"]

    def message(self, sym):
        bids, asks = self.books[sym].snapshot(self.levels)
        return {"type": "depth", "symbol": sym, "seq": self.last_seq.get(sym), "bids": bids, "asks": asks}

    def take_dirty(self):
        """Depth messages for symbols that changed since the last call.

        A crossed book is mid-update: the engine writes an order's ack to
        `order_events` and its trades to `trades` with separate XADDs, so one
        read can return the ack without the trades. Such a symbol stays dirty
        and is sent once its trades arrive. If it stays crossed for MAX_HOLD
        calls (which would be a bug), it is sent anyway with a warning."""
        out = []
        for s in sorted(self.dirty):
            if self.books[s].crossed() and self.held[s] < self.MAX_HOLD:
                self.held[s] += 1
                continue
            if self.held[s] >= self.MAX_HOLD:
                log.warning(f"depth: {s} book still crossed after {self.MAX_HOLD} updates; sending it")
            self.held.pop(s, None)
            out.append(self.message(s))
        self.dirty = {s for s in self.dirty if s in self.held}
        return out

    def all_messages(self):
        """Every symbol's book, for a newly connected client (crossed ones
        follow via take_dirty)."""
        return [self.message(s) for s in sorted(self.books) if not self.books[s].crossed()]


def rebuild_from_streams(tracker, r, upto, chunk=5000):
    """Replay retained engine events with seq <= upto[stream] into tracker,
    in seq order across streams. Events after that are still pending for the
    consumer and will be applied when it delivers them.

    Returns (events applied, complete). complete is False when the retained
    events don't cover seq 1..last contiguously (streams trimmed by
    EVENTS_MAXLEN, or Redis data lost): the books then miss orders whose
    events were trimmed."""
    events = []
    for stream, limit in upto.items():
        if not limit:
            continue
        start = "-"
        while True:
            entries = r.xrange(stream, min=start, max="+", count=chunk)
            done = len(entries) < chunk
            for entry_id, fields in entries:
                try:
                    ev = json.loads(fields.get("data") or fields.get(b"data"))
                except (TypeError, ValueError):
                    continue
                seq = ev.get("seq") if isinstance(ev, dict) else None
                if not isinstance(seq, int):
                    continue
                if seq > limit:
                    done = True
                    break
                events.append(ev)
            if done or not entries:
                break
            start = "(" + (entries[-1][0].decode() if isinstance(entries[-1][0], bytes) else entries[-1][0])
    events.sort(key=lambda e: e["seq"])
    for ev in events:
        tracker.apply(ev)
    complete = all(ev["seq"] == i + 1 for i, ev in enumerate(events))
    return len(events), complete
