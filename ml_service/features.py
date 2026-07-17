"""Turns raw trade ticks into the 16-dim feature vector the autoencoder eats."""
from collections import deque, defaultdict
import numpy as np

WINDOW_1M = 60
WINDOW_5M = 300


class SymbolFeatureState:
    def __init__(self):
        self.prices = deque(maxlen=WINDOW_5M)
        self.volumes = deque(maxlen=WINDOW_5M)
        self.last_price = None
        self.trade_count = 0

    def update(self, price, quantity):
        self.prices.append(price)
        self.volumes.append(quantity)
        self.last_price = price
        self.trade_count += 1

    def ma(self, window):
        if not self.prices:
            return 0.0
        return float(np.mean(list(self.prices)[-window:]))

    def price_std(self, window):
        vals = list(self.prices)[-window:]
        if len(vals) < 2:
            return 0.0
        return float(np.std(vals))


class FeatureExtractor:
    def __init__(self):
        self.state = defaultdict(SymbolFeatureState)

    def extract(self, trade):
        s = self.state[trade["symbol"]]
        price = float(trade["price"])
        qty = int(trade["quantity"])

        ma_1m = s.ma(WINDOW_1M) or price
        ma_5m = s.ma(WINDOW_5M) or price
        spread_proxy = abs(price - (s.last_price if s.last_price is not None else price))
        volatility_1m = s.price_std(WINDOW_1M)
        volatility_5m = s.price_std(WINDOW_5M)
        avg_vol_1m = float(np.mean(list(s.volumes)[-WINDOW_1M:])) if s.volumes else qty
        price_delta_pct = (price - ma_1m) / ma_1m if ma_1m else 0.0

        s.update(price, qty)

        return np.array([
            price,
            qty,
            spread_proxy,
            ma_1m,
            ma_5m,
            volatility_1m,
            volatility_5m,
            avg_vol_1m,
            price_delta_pct,
            qty / (avg_vol_1m + 1e-6),
            float(s.trade_count % 1000),
            abs(price - ma_5m),
            abs(price - ma_1m),
            min(qty, 10000) / 10000.0,
            1.0 if price_delta_pct > 0 else -1.0 if price_delta_pct < 0 else 0.0,
            volatility_1m / (volatility_5m + 1e-6),
        ], dtype=np.float32)
