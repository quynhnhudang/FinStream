"""
Shared market simulation.

Used by the live publisher (generator.py) AND by the offline training /
evaluation scripts (ml_service/train.py, ml_service/evaluate.py), so the
model is trained on exactly the order flow the live system produces.

  * OrderFlow      -- turns a jump-diffusion fair-price path into order
                      messages from many traders (market makers who rest,
                      cancel and reprice; takers who cross), optionally
                      injecting labeled anomalies.
  * ReferenceBook  -- pure-Python price-time-priority book with the same
                      semantics as engine/OrderBook.h.
  * MatchingEngine -- mirror of engine/Engine.h: order message -> the same
                      event dicts (ack / trade / cancel / modify / reject)
                      the C++ engine publishes. engine/test_differential.py
                      checks the two produce identical event streams.
  * simulate()     -- OrderFlow -> MatchingEngine for many symbols.

Anomaly types (ground truth travels in the message's "anomaly"/"event"
keys, which publishers strip before sending):
  fat_finger    order 50-200x normal size priced 2% through the market;
                remainder cancelled after a few ticks.
  off_market    normal-size order priced +/-15% from fair value.
  flash_crash   fair value drops 5-12% over 3 ticks, recovers over 10;
                every order quoted during the episode is labeled.
  spoofing      a spoofer rests a large order (20-80x normal) just behind
                the touch, trades on the OTHER side next tick, then cancels
                the large order.
  wash_trading  one trader rests an order and immediately crosses it with
                their own opposite order (self-trade).
"""
import heapq
import math
import random
from collections import deque

from jump_diffusion import MertonJumpDiffusion

ANOMALY_TYPES = ("fat_finger", "off_market", "flash_crash", "spoofing", "wash_trading")

# trader id ranges (ids are opaque to the detector; ranges are for humans)
MAKERS = range(1, 21)
TAKERS = range(21, 61)
SPOOFERS = range(61, 64)
WASHERS = range(64, 67)

SECONDS_PER_YEAR = 252 * 6.5 * 3600

# engine/OrderBook.h default price range, in ticks ($0.01 .. $2000.00)
MIN_TICK, MAX_TICK = 1, 200_000


def to_ticks(price):
    """Price -> integer cents, rounded exactly like engine/Protocol.h does
    after the generator formats the price with 2 decimals."""
    return int(float(f"{price:.2f}") * 100.0 + 0.5)


def make_price_model(rng):
    """Same parameters the live generator has always used."""
    return MertonJumpDiffusion(
        s0=rng.uniform(50, 400), mu=0.05, sigma=0.25,
        jump_intensity=15.0, jump_mean=-0.01, jump_std=0.03,
        seed=rng.randrange(1 << 31),
    )


def _counter(start=1):
    n = [start - 1]

    def nxt():
        n[0] += 1
        return n[0]
    return nxt


# --------------------------------------------------------------------------
# Order flow

class OrderFlow:
    """
    Order messages for one symbol; step() returns a list of dicts:
      {"type":"new", "id","symbol","side","price","quantity","trader",
       "anomaly": None|type, "event": None|int}
      {"type":"cancel", "id","symbol","trader"}
      {"type":"modify", "id","symbol","price","quantity","trader"}
    """

    def __init__(self, symbol, model, rng, next_id, anomaly_prob=0.0,
                 anomaly_types=ANOMALY_TYPES, tick_interval_s=0.2,
                 anomaly_ttl_ticks=5, maker_life_ticks=(3, 15), reprice_prob=0.3,
                 next_event=None):
        self.symbol = symbol
        self.model = model
        self.rng = rng
        self.next_id = next_id
        self.next_event = next_event or _counter()
        self.anomaly_prob = anomaly_prob
        self.anomaly_types = tuple(anomaly_types)
        self.dt = tick_interval_s / SECONDS_PER_YEAR
        self.anomaly_ttl = anomaly_ttl_ticks
        self.maker_life = maker_life_ticks
        self.reprice_prob = reprice_prob
        self.tick = 0
        self.fair = model.s
        self._crash = deque()
        self._crash_event = None
        self._pending = []   # heap of (due_tick, seq, action, payload)
        self._seq = 0

    # -- helpers
    def _schedule(self, delay, action, payload):
        self._seq += 1
        heapq.heappush(self._pending, (self.tick + delay, self._seq, action, payload))

    def _new(self, side, price, qty, trader, anomaly=None, event=None):
        return {"type": "new", "id": self.next_id(), "symbol": self.symbol, "side": side,
                "price": round(price, 2), "quantity": int(qty), "trader": trader,
                "anomaly": anomaly, "event": event}

    def _cancel(self, oid, trader):
        return {"type": "cancel", "id": oid, "symbol": self.symbol, "trader": trader}

    def _quotes(self):
        spread = max(self.fair * 0.0005, 0.01)
        return self.fair - spread, self.fair + spread

    def _start_crash(self):
        depth = self.rng.uniform(0.05, 0.12)
        drop = [1 - depth * (i + 1) / 3 for i in range(3)]
        hold = [1 - depth] * 2
        recover = [1 - depth * (1 - (i + 1) / 8) for i in range(8)]
        self._crash.extend(drop + hold + recover)
        self._crash_event = self.next_event()

    # -- scheduled actions (maker housekeeping, spoof steps)
    def _run_due(self, msgs):
        rng = self.rng
        while self._pending and self._pending[0][0] <= self.tick:
            _, _, action, p = heapq.heappop(self._pending)
            if action == "cancel":
                msgs.append(self._cancel(p["id"], p["trader"]))
            elif action == "maker":
                # market maker either pulls its leftover quote or reprices it
                # to the current touch (and pulls it a bit later)
                if rng.random() < self.reprice_prob:
                    bid, ask = self._quotes()
                    px = bid if p["side"] == "buy" else ask
                    msgs.append({"type": "modify", "id": p["id"], "symbol": self.symbol,
                                 "price": round(px, 2), "quantity": rng.randint(10, 100),
                                 "trader": p["trader"]})
                    self._schedule(rng.randint(*self.maker_life), "cancel", p)
                else:
                    msgs.append(self._cancel(p["id"], p["trader"]))
            elif action == "spoof_take":
                # trade on the opposite side of the resting spoof order
                bid, ask = self._quotes()
                side = "sell" if p["spoof_side"] == "buy" else "buy"
                px = self.fair * (0.999 if side == "sell" else 1.001)
                o = self._new(side, px, rng.randint(10, 100), p["trader"], "spoofing", p["event"])
                msgs.append(o)
                self._schedule(1, "cancel", {"id": p["spoof_id"], "trader": p["trader"]})
                self._schedule(1, "cancel", {"id": o["id"], "trader": p["trader"]})

    # -- anomalies that coexist with normal flow
    def _spoof(self, msgs):
        rng = self.rng
        trader = rng.choice(SPOOFERS)
        side = rng.choice(["buy", "sell"])
        bid, ask = self._quotes()
        behind = self.fair * 0.0005 * rng.uniform(1, 3)   # 1-3 half-spreads behind the touch
        px = bid - behind if side == "buy" else ask + behind
        ev = self.next_event()
        o = self._new(side, px, rng.randint(2000, 8000), trader, "spoofing", ev)
        msgs.append(o)
        self._schedule(1, "spoof_take", {"trader": trader, "spoof_id": o["id"],
                                         "spoof_side": side, "event": ev})

    def _wash(self, msgs):
        rng = self.rng
        trader = rng.choice(WASHERS)
        side = rng.choice(["buy", "sell"])
        other = "sell" if side == "buy" else "buy"
        qty = rng.randint(50, 500)
        ev = self.next_event()
        a = self._new(side, self.fair, qty, trader, "wash_trading", ev)
        b = self._new(other, self.fair, qty, trader, "wash_trading", ev)
        msgs += [a, b]
        self._schedule(self.anomaly_ttl, "cancel", {"id": a["id"], "trader": trader})
        self._schedule(self.anomaly_ttl, "cancel", {"id": b["id"], "trader": trader})

    def step(self):
        rng = self.rng
        self.tick += 1
        msgs = []
        self._run_due(msgs)

        self.fair = self.model.step(dt=self.dt)
        label, event = None, None
        if self._crash:
            self.fair *= self._crash.popleft()
            label, event = "flash_crash", self._crash_event
        elif self.anomaly_types and rng.random() < self.anomaly_prob:
            kind = rng.choice(self.anomaly_types)
            if kind == "flash_crash":
                self._start_crash()
                self.fair *= self._crash.popleft()
                label, event = "flash_crash", self._crash_event
            elif kind == "spoofing":
                self._spoof(msgs)
            elif kind == "wash_trading":
                self._wash(msgs)
            else:
                side = rng.choice(["buy", "sell"])
                sign = 1 if side == "buy" else -1
                if kind == "fat_finger":
                    qty, px = rng.randint(5000, 20000), self.fair * (1 + sign * 0.02)
                else:  # off_market
                    qty, px = rng.randint(10, 100), self.fair * (1 + sign * 0.15)
                trader = rng.choice(TAKERS)
                o = self._new(side, px, qty, trader, kind, self.next_event())
                msgs.append(o)
                self._schedule(self.anomaly_ttl, "cancel", {"id": o["id"], "trader": trader})
                return msgs

        # Normal flow: a market maker rests one side, a taker crosses it.
        bid, ask = self._quotes()
        maker, taker = rng.choice(MAKERS), rng.choice(TAKERS)
        maker_qty = rng.randint(10, 100)
        taker_qty = rng.randint(1, maker_qty)
        if rng.random() < 0.5:
            m = self._new("sell", ask, maker_qty, maker, label, event)
            t = self._new("buy", ask, taker_qty, taker, label, event)
        else:
            m = self._new("buy", bid, maker_qty, maker, label, event)
            t = self._new("sell", bid, taker_qty, taker, label, event)
        msgs += [m, t]
        self._schedule(rng.randint(*self.maker_life), "maker",
                       {"id": m["id"], "trader": maker, "side": m["side"]})
        return msgs


# --------------------------------------------------------------------------
# Book + engine (mirror of engine/OrderBook.h + engine/Engine.h)

class ReferenceBook:
    """Price-time priority book, integer tick prices. Levels are FIFO deques
    of entries [id, open_qty, trader, side_idx, price]; best prices come from
    heaps with lazy deletion. Semantics match engine/OrderBook.h."""

    def __init__(self):
        self.levels = ({}, {})   # (bids, asks): price -> deque
        self.heaps = ([], [])    # bids store -price so both are min-heaps
        self.index = {}          # order_id -> entry

    def _best(self, s):
        heap, levels = self.heaps[s], self.levels[s]
        while heap:
            px = -heap[0] if s == 0 else heap[0]
            lvl = levels.get(px)
            while lvl and lvl[0][1] == 0:     # skip cancelled entries
                lvl.popleft()
            if lvl:
                return px
            levels.pop(px, None)
            heapq.heappop(heap)
        return None

    def best_bid(self):
        return self._best(0)

    def best_ask(self):
        return self._best(1)

    def submit(self, order_id, side, price_ticks, qty, trader=0):
        """-> (result, fills). result: {"reject", "filled", "resting"};
        fills: (resting_id, incoming_id, price, qty, resting_trader)."""
        if qty <= 0 or order_id <= 0:
            return {"reject": "invalid_order"}, []
        if not MIN_TICK <= price_ticks <= MAX_TICK:
            return {"reject": "price_out_of_range"}, []
        if order_id in self.index:
            return {"reject": "duplicate_id"}, []
        s = 0 if side == "buy" else 1
        o = 1 - s
        fills, remaining = [], qty
        while remaining > 0:
            best = self._best(o)
            if best is None or (best > price_ticks if s == 0 else best < price_ticks):
                break
            entry = self.levels[o][best][0]
            traded = min(remaining, entry[1])
            fills.append((entry[0], order_id, best, traded, entry[2]))
            entry[1] -= traded
            remaining -= traded
            if entry[1] == 0:
                self.levels[o][best].popleft()
                del self.index[entry[0]]
        if remaining > 0:
            entry = [order_id, remaining, trader, s, price_ticks]
            lvl = self.levels[s].get(price_ticks)
            if lvl is None:
                lvl = self.levels[s][price_ticks] = deque()
                heapq.heappush(self.heaps[s], -price_ticks if s == 0 else price_ticks)
            lvl.append(entry)
            self.index[order_id] = entry
        return {"reject": None, "filled": qty - remaining, "resting": remaining}, fills

    def cancel(self, order_id):
        """-> entry copy [id, open_qty, trader, side_idx, price] or None (no-op)."""
        entry = self.index.pop(order_id, None)
        if entry is None:
            return None
        snapshot = list(entry)
        entry[1] = 0  # lazily removed from its level
        return snapshot

    def modify(self, order_id, price_ticks, qty):
        """Same rules as OrderBook::modify. -> (result, fills)."""
        entry = self.index.get(order_id)
        if entry is None:
            return {"reject": "unknown_order"}, []
        if price_ticks <= 0:
            return {"reject": "invalid_order"}, []
        if not MIN_TICK <= price_ticks <= MAX_TICK:
            return {"reject": "price_out_of_range"}, []
        trader, side = entry[2], ("buy", "sell")[entry[3]]
        if qty == 0:
            snap = self.cancel(order_id)
            return {"reject": None, "resting": 0, "kept": False, "trader": trader, "side": side,
                    "cancelled": snap[1]}, []
        if price_ticks == entry[4] and qty <= entry[1]:
            entry[1] = qty
            return {"reject": None, "resting": qty, "kept": True, "trader": trader, "side": side}, []
        self.cancel(order_id)
        res, fills = self.submit(order_id, side, price_ticks, qty, trader)
        res.update(kept=False, trader=trader, side=side)
        return res, fills

    def open_orders(self):
        return len(self.index)


class MatchingEngine:
    """Mirror of engine/Engine.h. process(msg, ts) -> list of event dicts
    with the same keys/values the C++ engine publishes."""

    def __init__(self):
        self.books = {}
        self.seq = 0   # engine-wide event sequence, +1 per event (like Engine.h)

    def book(self, symbol):
        b = self.books.get(symbol)
        if b is None:
            b = self.books[symbol] = ReferenceBook()
        return b

    @staticmethod
    def _trades(sym, side, incoming_trader, fills, ts):
        return [{"type": "trade", "symbol": sym, "price": px / 100.0, "quantity": q,
                 "resting_order_id": rid, "incoming_order_id": iid,
                 "resting_trader": rtrader, "incoming_trader": incoming_trader,
                 "side": side, "timestamp": ts}
                for rid, iid, px, q, rtrader in fills]

    def process(self, m, ts):
        events = self._process(m, ts)
        for e in events:
            self.seq += 1
            e["seq"] = self.seq
        return events

    def _process(self, m, ts):
        sym, oid, trader = m["symbol"], m["id"], m.get("trader", 0)
        book = self.book(sym)
        kind = m.get("type", "new")
        reject = lambda why: [{"type": "reject", "id": oid, "symbol": sym, "reason": why, "timestamp": ts}]
        if kind == "new":
            px = to_ticks(m["price"])
            res, fills = book.submit(oid, m["side"], px, m["quantity"], trader)
            if res["reject"]:
                return reject(res["reject"])
            return [{"type": "ack", "id": oid, "symbol": sym, "trader": trader, "side": m["side"],
                     "price": px / 100.0, "quantity": m["quantity"], "timestamp": ts}] + \
                self._trades(sym, m["side"], trader, fills, ts)
        if kind == "cancel":
            snap = book.cancel(oid)
            if snap is None:
                return reject("unknown_order")
            return [{"type": "cancel", "id": oid, "symbol": sym, "trader": snap[2],
                     "side": ("buy", "sell")[snap[3]], "remaining": snap[1], "timestamp": ts}]
        if kind == "modify":
            px = to_ticks(m["price"])
            res, fills = book.modify(oid, px, m["quantity"])
            if res["reject"]:
                return reject(res["reject"])
            return [{"type": "modify", "id": oid, "symbol": sym, "trader": res["trader"],
                     "side": res["side"], "price": px / 100.0, "quantity": m["quantity"],
                     "priority_kept": res["kept"], "timestamp": ts}] + \
                self._trades(sym, res["side"], res["trader"], fills, ts)
        raise ValueError(f"unknown message type {kind!r}")


# --------------------------------------------------------------------------

def simulate(n_symbols=8, n_ticks=2000, seed=0, anomaly_prob=0.0,
             anomaly_types=ANOMALY_TYPES, tick_interval_s=0.2,
             start_ms=1_700_000_000_000, return_orders=False):
    """
    Run OrderFlow -> MatchingEngine for n_symbols symbols, interleaved tick
    by tick like the live generator. tick_interval_s is either one value or
    a (lo, hi) range: each symbol then gets its own interval, log-uniform in
    the range, so the data covers quiet and busy symbols. Returns the engine event stream (dicts
    shaped exactly like the C++ engine's messages). Trade events also carry
    ground truth: "label" (0/1), "anomaly_type", "event".
    With return_orders=True, returns (events, orders) where orders are the
    wire messages (with "ts") -- what the C++ replay harness consumes.
    """
    rng = random.Random(seed)
    next_id, next_event = _counter(), _counter()
    symbols = [f"SYM{i:02d}" for i in range(n_symbols)]
    if isinstance(tick_interval_s, (tuple, list)):
        lo, hi = math.log(tick_interval_s[0]), math.log(tick_interval_s[1])
        interval = {s: math.exp(rng.uniform(lo, hi)) for s in symbols}
    else:
        interval = {s: tick_interval_s for s in symbols}
    flows = {s: OrderFlow(s, make_price_model(rng), random.Random(rng.randrange(1 << 31)),
                          next_id, anomaly_prob, anomaly_types, interval[s],
                          next_event=next_event)
             for s in symbols}
    engine = MatchingEngine()
    labels = {}   # order_id -> (anomaly_type, event)
    events, orders = [], []
    for t in range(n_ticks):
        for sym in symbols:
            ts = start_ms + int(t * interval[sym] * 1000)
            for m in flows[sym].step():
                if m.get("anomaly"):
                    labels[m["id"]] = (m["anomaly"], m["event"])
                if return_orders:
                    orders.append(wire_message(m, ts))
                for ev in engine.process(m, ts):
                    if ev["type"] == "trade":
                        lab = labels.get(ev["incoming_order_id"]) or labels.get(ev["resting_order_id"])
                        ev["label"] = int(lab is not None)
                        ev["anomaly_type"] = lab[0] if lab else None
                        ev["event"] = lab[1] if lab else None
                    events.append(ev)
    return (events, orders) if return_orders else events


def trades_only(events):
    return [e for e in events if e["type"] == "trade"]


def wire_message(m, ts=None):
    """Order message as published to Redis: labels stripped, price as a
    2-decimal string."""
    out = {k: v for k, v in m.items() if k not in ("anomaly", "event")}
    if "price" in out:
        out["price"] = f"{out['price']:.2f}"
    if ts is not None:
        out["ts"] = ts
    return out
