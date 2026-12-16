"""
Turns raw trade ticks into the 16-dim feature vector the autoencoder eats.

Design notes
* Every feature is scale-free (log returns, log ratios, z-scores), so a $50
  stock and a $400 stock produce comparable vectors and one model serves all
  symbols. Raw prices are deliberately NOT features.
* Rolling history is kept per *aggressor order*, not per fill. One incoming
  order that sweeps 200 resting orders prints 200 fills; if each fill went
  into the window, a single sweep would flood the history and make the
  normal trades after it look anomalous for hundreds of trades. Instead the
  fills of the current aggressor are compared against history built from
  previous aggressors, and the aggressor is committed to history (last fill
  price, total quantity) when the next one starts.
* Window statistics are robust (median, and MAD scaled to match a std for
  Gaussian data). With mean/std, one 15% off-market print inflates the
  "volatility" of the next 300 aggressors and every normal trade in that
  stretch looks anomalous; a median/MAD barely moves.
* Windows are counted in aggressor orders, not wall-clock time.
* Order-level features (17-24) come from the engine's order_events stream
  (ack / cancel / modify) via OrderTracker: per-trader time-decayed counts
  and each trader's currently open orders. Feed those events to
  FeatureExtractor.observe() in the order the engine published them.
"""
import math
from collections import deque, defaultdict

import numpy as np

WINDOW_SHORT = 60
WINDOW_LONG = 300
EPS_LOGPX = 1e-4   # 1bp floor on price dispersion so z-scores stay finite
EPS_LOGQ = 0.05
Z_CLIP = 50.0      # z-scores beyond this carry no extra information

FEATURE_NAMES = (
    "ret_1",              # log(p / last price of previous aggressor)
    "fill_index",         # log1p(# earlier fills by this same aggressor)
    "log_qty",            # log fill quantity
    "dev_ma_short",       # log p - median(log p) over short window
    "dev_ma_long",
    "trend",              # median(log p) short - long
    "vol_short",          # robust std (MAD) of aggressor-to-aggressor log returns
    "vol_long",
    "z_px_short",         # dev_ma_short / MAD(log p) short
    "z_px_long",
    "z_ret",              # ret_1 / vol_long
    "qty_ratio_short",    # log(aggressor qty so far / median aggressor qty) short
    "qty_ratio_long_med", # log(aggressor qty so far / median aggressor qty) long
    "z_log_qty",          # robust z of log aggressor qty so far, long window
    "vol_ratio",          # vol_short / vol_long
    "sweep_px",           # log(p / this aggressor's first fill price)
    # --- order-level (need order_events) ---
    "self_trade",         # 1 if resting and incoming trader are the same
    "resting_age",        # log1p(seconds the resting order sat on the book)
    "inc_cancel_ratio",   # incoming trader: log1p(# cancels) - log1p(# fills), decayed
    "inc_order_to_trade", # incoming trader: log1p(orders placed) - log1p(fills), decayed
    "rest_cancel_ratio",  # same two for the resting trader
    "rest_order_to_trade",
    "inc_opposite_open",  # incoming trader's open qty on the other side vs this fill size
    "rest_opposite_open", # resting trader's open qty on the other side vs this fill size
)
ORDER_HALF_LIFE_S = 30.0
N_FEATURES = len(FEATURE_NAMES)


def _clip(z):
    return max(-Z_CLIP, min(Z_CLIP, z))


def _median_mad(a):
    """(median, 1.4826 * median absolute deviation) -- robust mean/std."""
    med = float(np.median(a))
    return med, 1.4826 * float(np.median(np.abs(a - med)))


class SymbolFeatureState:
    def __init__(self):
        self.log_prices = deque(maxlen=WINDOW_LONG)   # per committed aggressor
        self.log_qtys = deque(maxlen=WINDOW_LONG)
        self.qtys = deque(maxlen=WINDOW_LONG)
        self.rets = deque(maxlen=WINDOW_LONG)
        self.last_log_price = None
        # current (uncommitted) aggressor
        self.aggr_id = None
        self.aggr_fills = 0
        self.aggr_qty = 0
        self.aggr_first_log_p = 0.0
        self.aggr_last_log_p = 0.0

    def commit(self):
        if self.aggr_id is None:
            return
        lp = self.aggr_last_log_p
        if self.last_log_price is not None:
            self.rets.append(lp - self.last_log_price)
        self.log_prices.append(lp)
        self.log_qtys.append(math.log(self.aggr_qty))
        self.qtys.append(self.aggr_qty)
        self.last_log_price = lp
        self.aggr_id = None


class TraderStats:
    """Exponentially time-decayed activity counters for one trader."""
    __slots__ = ("placed", "fills", "cancels", "last_ts", "open_qty")

    def __init__(self):
        self.placed = self.fills = self.cancels = 0.0
        self.last_ts = None
        self.open_qty = [0, 0]   # buy, sell (per symbol handled by caller key)

    def decay(self, ts):
        if self.last_ts is not None and ts > self.last_ts:
            f = 0.5 ** ((ts - self.last_ts) / 1000.0 / ORDER_HALF_LIFE_S)
            self.placed *= f
            self.fills *= f
            self.cancels *= f
        if self.last_ts is None or ts > self.last_ts:
            self.last_ts = ts

    def cancel_ratio(self):
        # Count-based, the usual surveillance definition. Quantity-based let
        # one cancelled fat-finger remainder (thousands of shares) make an
        # ordinary trader look like a spoofer for minutes afterwards.
        return math.log1p(self.cancels) - math.log1p(self.fills)

    def order_to_trade(self):
        return math.log1p(self.placed) - math.log1p(self.fills)


SIDE = {"buy": 0, "sell": 1}


class OrderTracker:
    """Open orders and per-trader stats, rebuilt from engine events."""

    def __init__(self):
        self.orders = {}                       # id -> [trader, side_idx, open_qty, placed_ts, symbol]
        self.traders = defaultdict(TraderStats)  # (symbol, trader) -> stats

    def _stats(self, symbol, trader, ts):
        st = self.traders[(symbol, trader)]
        st.decay(ts)
        return st

    def _reduce(self, oid, qty):
        o = self.orders.get(oid)
        if o is None:
            return
        q = min(qty, o[2])
        o[2] -= q
        self.traders[(o[4], o[0])].open_qty[o[1]] -= q
        if o[2] <= 0:
            del self.orders[oid]

    def observe(self, ev):
        kind, ts, sym = ev.get("type"), ev.get("timestamp", 0), ev.get("symbol")
        if kind == "ack":
            st = self._stats(sym, ev["trader"], ts)
            st.placed += 1
            side = SIDE[ev["side"]]
            self.orders[ev["id"]] = [ev["trader"], side, ev["quantity"], ts, sym]
            st.open_qty[side] += ev["quantity"]
        elif kind == "cancel":
            st = self._stats(sym, ev["trader"], ts)
            st.cancels += 1
            self._reduce(ev["id"], ev["remaining"])
            self.orders.pop(ev["id"], None)
        elif kind == "modify":
            o = self.orders.get(ev["id"])
            if o is not None:
                st = self.traders[(sym, o[0])]
                st.open_qty[o[1]] += ev["quantity"] - o[2]
                o[2] = ev["quantity"]
                if o[2] <= 0:
                    del self.orders[ev["id"]]

    def trade_features(self, t, fill_size):
        """Features 17-24 for trade t (before it is applied)."""
        ts, sym = t.get("timestamp", 0), t["symbol"]
        rt, it = t.get("resting_trader"), t.get("incoming_trader")
        rest = self.orders.get(t.get("resting_order_id"))
        age = max(ts - rest[3], 0) / 1000.0 if rest else 0.0
        si = self._stats(sym, it, ts)
        sr = self._stats(sym, rt, ts)
        inc_side = SIDE.get(t.get("side"), 0)
        rest_side = 1 - inc_side
        lf = math.log1p(fill_size)
        # opposite-side open qty, excluding the order taking part in this trade
        inc_opp = si.open_qty[1 - inc_side]
        rest_opp = sr.open_qty[1 - rest_side]
        return [
            1.0 if (rt is not None and rt == it and rt != 0) else 0.0,
            math.log1p(age),
            si.cancel_ratio(), si.order_to_trade(),
            sr.cancel_ratio(), sr.order_to_trade(),
            math.log1p(max(inc_opp, 0)) - lf,
            math.log1p(max(rest_opp, 0)) - lf,
        ]

    def apply_trade(self, t):
        ts, sym, q = t.get("timestamp", 0), t["symbol"], int(t["quantity"])
        for trader in {t.get("resting_trader"), t.get("incoming_trader")}:
            st = self._stats(sym, trader, ts)
            st.fills += 1
        self._reduce(t.get("resting_order_id"), q)
        self._reduce(t.get("incoming_order_id"), q)


class FeatureExtractor:
    """Stateful: trades must be fed in arrival order (the engine publishes
    all fills of one incoming order consecutively), and order events via
    observe() interleaved in the order the engine published them."""

    def __init__(self):
        self.state = defaultdict(SymbolFeatureState)
        self.orders = OrderTracker()

    def observe(self, event):
        """Order event (ack/cancel/modify/reject) from the engine."""
        self.orders.observe(event)

    def process(self, event):
        """Any engine event; returns a feature vector for trades, else None."""
        if event.get("type", "trade") == "trade":
            return self.extract(event)
        self.observe(event)
        return None

    def extract(self, trade):
        s = self.state[trade["symbol"]]
        p = float(trade["price"])
        q = max(int(trade["quantity"]), 1)
        log_p, log_q = math.log(p), math.log(q)

        aggr = trade.get("incoming_order_id")
        if aggr is None or aggr != s.aggr_id:
            s.commit()
            s.aggr_id = aggr if aggr is not None else object()
            s.aggr_fills, s.aggr_qty = 0, 0
            s.aggr_first_log_p = log_p
        fill_index = s.aggr_fills
        s.aggr_fills += 1
        s.aggr_qty += q
        s.aggr_last_log_p = log_p
        log_aq = math.log(s.aggr_qty)

        ret = log_p - s.last_log_price if s.last_log_price is not None else 0.0

        if s.log_prices:
            lp = np.fromiter(s.log_prices, dtype=np.float64)
            lq = np.fromiter(s.log_qtys, dtype=np.float64)
            qs = np.fromiter(s.qtys, dtype=np.float64)
            mean_s, std_px_s = _median_mad(lp[-WINDOW_SHORT:])
            mean_l, std_px_l = _median_mad(lp)
            qty_ratio_s = log_aq - math.log(np.median(qs[-WINDOW_SHORT:]))
            qty_ratio_l = log_aq - math.log(np.median(qs))
            med_lq, mad_lq = _median_mad(lq)
            z_lq = (log_aq - med_lq) / (mad_lq + EPS_LOGQ)
        else:
            mean_s = mean_l = log_p
            std_px_s = std_px_l = 0.0
            qty_ratio_s = qty_ratio_l = z_lq = 0.0

        if len(s.rets) >= 2:
            r = np.fromiter(s.rets, dtype=np.float64)
            vol_s, vol_l = _median_mad(r[-WINDOW_SHORT:])[1], _median_mad(r)[1]
        else:
            vol_s = vol_l = 0.0

        dev_s, dev_l = log_p - mean_s, log_p - mean_l

        order_feats = self.orders.trade_features(trade, q)
        self.orders.apply_trade(trade)

        return np.array([
            ret,
            math.log1p(fill_index),
            log_q,
            dev_s,
            dev_l,
            mean_s - mean_l,
            vol_s,
            vol_l,
            _clip(dev_s / (std_px_s + EPS_LOGPX)),
            _clip(dev_l / (std_px_l + EPS_LOGPX)),
            _clip(ret / (vol_l + EPS_LOGPX)),
            qty_ratio_s,
            qty_ratio_l,
            _clip(z_lq),
            vol_s / (vol_l + EPS_LOGPX),
            log_p - s.aggr_first_log_p,
            *order_feats,
        ], dtype=np.float32)
