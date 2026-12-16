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


def featurize(trades):
    """Feed trades through a fresh FeatureExtractor in arrival order."""
    fx = FeatureExtractor()
    return np.stack([fx.extract(t) for t in trades])


def clean_dataset(n_symbols, n_ticks, seed):
    trades = market_sim.simulate(n_symbols=n_symbols, n_ticks=n_ticks, seed=seed, anomaly_prob=0.0)
    return trades, featurize(trades)


def labeled_dataset(n_symbols, n_ticks, seed, anomaly_prob=0.01,
                    anomaly_types=market_sim.ANOMALY_TYPES):
    trades = market_sim.simulate(n_symbols=n_symbols, n_ticks=n_ticks, seed=seed,
                                 anomaly_prob=anomaly_prob, anomaly_types=anomaly_types)
    return trades, featurize(trades)
