"""
Shared market simulation.

Used by the live publisher (generator.py) AND by the offline training /
evaluation scripts (ml_service/train.py, ml_service/evaluate.py), so the
model is trained on exactly the order flow the live system produces.

  * OrderFlow     -- turns a jump-diffusion fair-price path into order
                     messages (the maker/taker pattern the generator has
                     always published), optionally injecting labeled
                     anomalies.
  * ReferenceBook -- small pure-Python price-time-priority matcher with the
                     same semantics as engine/OrderBook.h (fills print at the
                     resting order's price). Lets us turn order flow into a
                     trade stream offline without the C++ engine.
  * simulate()    -- OrderFlow -> ReferenceBook for many symbols, returning
                     the labeled trade stream.

Anomaly types (ground truth is carried on each order, never sent on the wire):
  fat_finger   -- order 50-200x normal size, priced 2% through the market,
                  so it sweeps the book and its remainder rests off-market.
  off_market   -- normal-size order priced +/-15% away from fair value.
  flash_crash  -- fair value drops 5-12% over a few ticks then recovers;
                  every order quoted during the episode is labeled.
"""
import heapq
import random
from collections import deque

from jump_diffusion import MertonJumpDiffusion

ANOMALY_TYPES = ("fat_finger", "off_market", "flash_crash")

# one tick of simulated time == one second of a 6.5h trading day, scaled by
# the tick interval (same convention generator.py has always used)
SECONDS_PER_YEAR = 252 * 6.5 * 3600


def to_ticks(price):
    """Price -> integer cents, rounded exactly like engine/main.cpp does
    after the generator formats the price with 2 decimals."""
    return int(float(f"{price:.2f}") * 100.0 + 0.5)


def make_price_model(rng):
    """Same parameters the live generator has always used."""
    return MertonJumpDiffusion(
        s0=rng.uniform(50, 400), mu=0.05, sigma=0.25,
        jump_intensity=15.0, jump_mean=-0.01, jump_std=0.03,
        seed=rng.randrange(1 << 31),
    )


class OrderFlow:
    """
    Order messages for one symbol. step() returns a list of dicts:
      {"type": "new", "id", "symbol", "side", "price", "quantity",
       "anomaly": None | type, "event": None | int}
      {"type": "cancel", "id", "symbol"}
    "anomaly"/"event" are ground-truth labels; publishers must strip them.
    """

    def __init__(self, symbol, model, rng, next_id, anomaly_prob=0.0,
                 anomaly_types=ANOMALY_TYPES, tick_interval_s=0.2,
                 anomaly_ttl_ticks=5, next_event=None):
        self.symbol = symbol
        self.model = model
        self.rng = rng
        self.next_id = next_id            # callable -> globally unique order id
        self.next_event = next_event or _counter()
        self.anomaly_prob = anomaly_prob
        self.anomaly_types = tuple(anomaly_types)
        self.dt = tick_interval_s / SECONDS_PER_YEAR
        self.anomaly_ttl = anomaly_ttl_ticks
        self.tick = 0
        self._crash = deque()             # remaining fair-value multipliers
        self._crash_event = None
        self._pending_cancels = []        # (due_tick, order_id)

    def _order(self, side, price, qty, anomaly=None, event=None):
        return {"type": "new", "id": self.next_id(), "symbol": self.symbol,
                "side": side, "price": round(price, 2), "quantity": int(qty),
                "anomaly": anomaly, "event": event}

    def _start_crash(self):
        depth = self.rng.uniform(0.05, 0.12)
        drop = [1 - depth * (i + 1) / 3 for i in range(3)]
        hold = [1 - depth] * 2
        recover = [1 - depth * (1 - (i + 1) / 8) for i in range(8)]
        self._crash.extend(drop + hold + recover)
        self._crash_event = self.next_event()

    def step(self):
        rng = self.rng
        self.tick += 1
        msgs = []

        # cancels that have come due (remainders of injected orders)
        while self._pending_cancels and self._pending_cancels[0][0] <= self.tick:
            _, oid = heapq.heappop(self._pending_cancels)
            msgs.append({"type": "cancel", "id": oid, "symbol": self.symbol})

        fair = self.model.step(dt=self.dt)

        label, event = None, None
        if self._crash:
            fair *= self._crash.popleft()
            label, event = "flash_crash", self._crash_event
        elif self.anomaly_types and rng.random() < self.anomaly_prob:
            kind = rng.choice(self.anomaly_types)
            if kind == "flash_crash":
                self._start_crash()
                fair *= self._crash.popleft()
                label, event = "flash_crash", self._crash_event
            else:
                side = rng.choice(["buy", "sell"])
                sign = 1 if side == "buy" else -1
                if kind == "fat_finger":
                    qty = rng.randint(5000, 20000)
                    price = fair * (1 + sign * 0.02)
                else:  # off_market
                    qty = rng.randint(10, 100)
                    price = fair * (1 + sign * 0.15)
                o = self._order(side, price, qty, kind, self.next_event())
                msgs.append(o)
                heapq.heappush(self._pending_cancels, (self.tick + self.anomaly_ttl, o["id"]))
                return msgs

        # Normal flow: rest one side, then cross it with a taker -- two-sided
        # quotes that never cross would just sit on the book forever.
        spread = max(fair * 0.0005, 0.01)
        bid, ask = fair - spread, fair + spread
        maker_qty = rng.randint(10, 100)
        taker_qty = rng.randint(1, maker_qty)
        if rng.random() < 0.5:
            msgs.append(self._order("sell", ask, maker_qty, label, event))
            msgs.append(self._order("buy", ask, taker_qty, label, event))
        else:
            msgs.append(self._order("buy", bid, maker_qty, label, event))
            msgs.append(self._order("sell", bid, taker_qty, label, event))
        return msgs


class ReferenceBook:
    """
    Price-time priority book for one symbol, prices in integer ticks.
    Levels are FIFO deques of [order_id, remaining_qty]; best prices come
    from heaps with lazy deletion of emptied levels.
    """

    def __init__(self):
        self.levels = ({}, {})   # (bids, asks): price -> deque
        self.heaps = ([], [])    # bids store -price so both are min-heaps
        self.index = {}          # order_id -> (side_idx, price, entry)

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

    def submit(self, order_id, side, price_ticks, qty):
        """Returns fills as (resting_id, incoming_id, price_ticks, qty)."""
        s = 0 if side == "buy" else 1
        o = 1 - s
        fills = []
        while qty > 0:
            best = self._best(o)
            if best is None or (best > price_ticks if s == 0 else best < price_ticks):
                break
            lvl = self.levels[o][best]
            entry = lvl[0]
            traded = min(qty, entry[1])
            fills.append((entry[0], order_id, best, traded))
            entry[1] -= traded
            qty -= traded
            if entry[1] == 0:
                lvl.popleft()
                del self.index[entry[0]]
        if qty > 0:
            entry = [order_id, qty]
            lvl = self.levels[s].get(price_ticks)
            if lvl is None:
                lvl = self.levels[s][price_ticks] = deque()
                heapq.heappush(self.heaps[s], -price_ticks if s == 0 else price_ticks)
            lvl.append(entry)
            self.index[order_id] = (s, price_ticks, entry)
        return fills

    def cancel(self, order_id):
        """Cancel resting order; unknown/already-filled ids are a no-op."""
        rec = self.index.pop(order_id, None)
        if rec is None:
            return False
        rec[2][1] = 0  # lazily removed from its level
        return True


def _counter(start=1):
    n = [start - 1]

    def nxt():
        n[0] += 1
        return n[0]
    return nxt


def simulate(n_symbols=8, n_ticks=2000, seed=0, anomaly_prob=0.0,
             anomaly_types=ANOMALY_TYPES, tick_interval_s=0.2,
             start_ms=1_700_000_000_000):
    """
    Run OrderFlow -> ReferenceBook for n_symbols symbols, interleaved tick by
    tick like the live generator. Returns a list of trade dicts in the same
    shape the engine publishes, plus ground-truth "label" (0/1),
    "anomaly_type" and "event" fields.
    """
    rng = random.Random(seed)
    next_id, next_event = _counter(), _counter()
    symbols = [f"SYM{i:02d}" for i in range(n_symbols)]
    flows, books = {}, {}
    for sym in symbols:
        flows[sym] = OrderFlow(sym, make_price_model(rng), random.Random(rng.randrange(1 << 31)),
                               next_id, anomaly_prob, anomaly_types, tick_interval_s,
                               next_event=next_event)
        books[sym] = ReferenceBook()

    labels = {}   # order_id -> (anomaly_type, event) for labeled orders
    trades = []
    for t in range(n_ticks):
        ts = start_ms + int(t * tick_interval_s * 1000)
        for sym in symbols:
            book = books[sym]
            for m in flows[sym].step():
                if m["type"] == "cancel":
                    book.cancel(m["id"])
                    continue
                if m["anomaly"]:
                    labels[m["id"]] = (m["anomaly"], m["event"])
                for resting, incoming, px, q in book.submit(
                        m["id"], m["side"], to_ticks(m["price"]), m["quantity"]):
                    lab = labels.get(incoming) or labels.get(resting)
                    trades.append({
                        "symbol": sym, "price": px / 100.0, "quantity": q,
                        "resting_order_id": resting, "incoming_order_id": incoming,
                        "timestamp": ts,
                        "label": int(lab is not None),
                        "anomaly_type": lab[0] if lab else None,
                        "event": lab[1] if lab else None,
                    })
    return trades
