"""
Offline datasets for train.py / evaluate.py, built from the same simulation
the live generator publishes (data_gen/market_sim.py) and the same
FeatureExtractor the live service uses.
"""
import os
import sys

import numpy as np

_DATA_GEN = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data_gen")
if _DATA_GEN not in sys.path:
    sys.path.insert(0, _DATA_GEN)

import market_sim  # noqa: E402
from features import FeatureExtractor  # noqa: E402


def featurize(events):
    """Feed the engine event stream through a fresh FeatureExtractor in
    order. Returns (trades, feature matrix) -- one row per trade."""
    fx = FeatureExtractor()
    trades, rows = [], []
    for ev in events:
        vec = fx.process(ev)
        if vec is not None:
            trades.append(ev)
            rows.append(vec)
    return trades, np.stack(rows)


# Per-symbol tick interval range used for training AND evaluation, so the
# model sees both quiet and busy symbols (order-level features decay in
# wall-clock time, so activity rate matters). Live default is 0.2s.
TICK_RANGE_S = (0.05, 0.5)


def clean_dataset(n_symbols, n_ticks, seed, tick_interval_s=TICK_RANGE_S):
    events = market_sim.simulate(n_symbols=n_symbols, n_ticks=n_ticks, seed=seed, anomaly_prob=0.0,
                                 tick_interval_s=tick_interval_s)
    return featurize(events)


def labeled_dataset(n_symbols, n_ticks, seed, anomaly_prob=0.01,
                    anomaly_types=market_sim.ANOMALY_TYPES, tick_interval_s=TICK_RANGE_S):
    events = market_sim.simulate(n_symbols=n_symbols, n_ticks=n_ticks, seed=seed,
                                 anomaly_prob=anomaly_prob, anomaly_types=anomaly_types,
                                 tick_interval_s=tick_interval_s)
    return featurize(events)
