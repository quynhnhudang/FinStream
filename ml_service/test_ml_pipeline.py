"""Tests for the training/scoring pipeline. Run: cd ml_service && pytest -q"""
import logging

import numpy as np
import pytest
import torch
from sklearn.metrics import average_precision_score

from artifacts import DEFAULT_DIR, Scorer, load_artifacts, save_artifacts
from autoencoder import TradeAutoencoder
from dataset import clean_dataset, labeled_dataset, market_sim
from features import FEATURE_NAMES, N_FEATURES, FeatureExtractor
from scaler import RobustScaler


# ---------------------------------------------------------------- scaler

def test_scaler_round_trip():
    rng = np.random.default_rng(0)
    X = rng.normal(5, 3, size=(500, 4))
    X[:, 2] = 7.0  # constant column: IQR 0 and std 0 -> scale falls back to 1
    sc = RobustScaler().fit(X)
    Z = sc.transform(X)
    assert np.allclose(np.median(Z[:, [0, 1, 3]], axis=0), 0, atol=1e-5)
    assert np.allclose(sc.inverse_transform(Z), X, atol=1e-4)
    assert sc.scale[2] == RobustScaler.MIN_SCALE
    sc2 = RobustScaler.from_dict(sc.to_dict())
    assert np.array_equal(sc2.transform(X), Z)


def test_scaler_clips_extremes():
    sc = RobustScaler().fit(np.random.default_rng(0).normal(size=(200, 2)))
    Z = sc.transform(np.array([[1e9, -1e9]]))
    assert Z.tolist() == [[20.0, -20.0]]
    assert RobustScaler.from_dict(sc.to_dict()).clip == 20.0


def test_scaler_rejects_unknown_type():
    with pytest.raises(ValueError):
        RobustScaler.from_dict({"type": "minmax", "center": [0], "scale": [1]})


# ---------------------------------------------------------------- artifacts

def _tiny_bundle(tmp_path):
    torch.manual_seed(1)
    model = TradeAutoencoder(N_FEATURES).eval()
    sc = RobustScaler().fit(np.random.default_rng(1).normal(size=(100, N_FEATURES)))
    save_artifacts(model, sc, {"trained_at": "test"}, str(tmp_path))
    return model, sc


def test_artifact_save_load_round_trip(tmp_path):
    model, sc = _tiny_bundle(tmp_path)
    model2, sc2, meta = load_artifacts(str(tmp_path))
    assert meta["feature_names"] == list(FEATURE_NAMES)
    X = np.random.default_rng(2).normal(size=(10, N_FEATURES))
    assert np.allclose(Scorer(model, sc).mse_batch(X), Scorer(model2, sc2).mse_batch(X))


def test_artifact_feature_mismatch_is_rejected(tmp_path):
    _tiny_bundle(tmp_path)
    meta_path = tmp_path / "metadata.json"
    meta_path.write_text(meta_path.read_text().replace('"ret_1"', '"price"'))
    with pytest.raises(ValueError):
        load_artifacts(str(tmp_path))


def test_missing_artifacts_fall_back_loudly(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        scorer = Scorer.from_artifacts(str(tmp_path / "nope"))
    assert scorer.trained is False
    assert "RANDOM weights" in caplog.text


# ---------------------------------------------------------------- features

def test_features_are_price_scale_invariant():
    trades, _ = clean_dataset(2, 300, seed=3)
    scaled = [dict(t, price=t["price"] * 3.0) for t in trades]
    fa, fb = FeatureExtractor(), FeatureExtractor()
    A = np.stack([fa.extract(t) for t in trades])
    B = np.stack([fb.extract(t) for t in scaled])
    assert A.shape == (len(trades), N_FEATURES)
    assert np.allclose(A, B, atol=1e-4)


def test_one_aggressor_sweep_enters_history_once():
    fx = FeatureExtractor()
    base = {"symbol": "X", "quantity": 10}
    fx.extract(dict(base, price=100.0, incoming_order_id=1))
    for i in range(50):  # one order sweeping 50 levels
        fx.extract(dict(base, price=100.0 + 0.01 * i, incoming_order_id=2))
    st = fx.state["X"]
    assert len(st.log_prices) == 1          # only order 1 committed so far
    assert st.aggr_fills == 50 and st.aggr_qty == 500
    fx.extract(dict(base, price=100.2, incoming_order_id=3))
    assert len(st.log_prices) == 2          # the sweep committed as one entry


# ---------------------------------------------------------------- reference book

def test_reference_book_price_time_priority_and_cancel():
    b = market_sim.ReferenceBook()
    b.submit(1, "sell", 10100, 5, trader=1)
    b.submit(2, "sell", 10000, 5, trader=2)
    b.submit(3, "sell", 10000, 5, trader=3)
    assert b.cancel(99) is None              # unknown id: no-op
    res, fills = b.submit(4, "buy", 10100, 12, trader=4)
    assert [(f[0], f[2], f[3], f[4]) for f in fills] == [(2, 10000, 5, 2), (3, 10000, 5, 3), (1, 10100, 2, 1)]
    assert res == {"reject": None, "filled": 12, "resting": 0}
    assert b.cancel(1)[1] == 3               # 3 left open
    assert b.best_ask() is None
    assert b.cancel(1) is None


def test_order_events_drive_order_features():
    """Spoofing signature: a trader selling while holding a big resting bid."""
    fx = FeatureExtractor()
    i_opp = FEATURE_NAMES.index("inc_opposite_open")
    i_self = FEATURE_NAMES.index("self_trade")
    fx.observe({"type": "ack", "id": 1, "symbol": "X", "trader": 7, "side": "buy",
                "price": 99.0, "quantity": 5000, "timestamp": 0})
    trade = {"type": "trade", "symbol": "X", "price": 100.0, "quantity": 50, "resting_order_id": 2,
             "incoming_order_id": 3, "resting_trader": 8, "incoming_trader": 7, "side": "sell",
             "timestamp": 100}
    v = fx.extract(trade)
    assert v[i_opp] > 4 and v[i_self] == 0
    fx.observe({"type": "cancel", "id": 1, "symbol": "X", "trader": 7, "side": "buy",
                "remaining": 5000, "timestamp": 200})
    assert fx.orders.traders[("X", 7)].open_qty == [0, 0]
    assert fx.extract(dict(trade, resting_trader=7, timestamp=300))[i_self] == 1.0


# ---------------------------------------------------------------- regression

@pytest.fixture(scope="module")
def labeled():
    trades, X = labeled_dataset(8, 2000, seed=4242, anomaly_prob=0.004)
    return np.array([t["label"] for t in trades]), X


def test_trained_model_beats_random_weights(labeled):
    """The committed trained model must rank anomalies better than the
    random-weights, unscaled model the service used to run."""
    y, X = labeled
    trained = average_precision_score(y, Scorer.from_artifacts(DEFAULT_DIR).mse_batch(X))
    random_aps = []
    for seed in range(3):
        torch.manual_seed(seed)
        rnd = Scorer(TradeAutoencoder(N_FEATURES), RobustScaler.identity(N_FEATURES), trained=False)
        random_aps.append(average_precision_score(y, rnd.mse_batch(X)))
    assert trained > max(random_aps), (trained, random_aps)
    assert trained > 3 * y.mean()


def test_trained_threshold_is_calibrated_on_clean_data():
    """On fresh clean data, the stored p99 validation cutoff should flag
    roughly 1% of trades (allowing slack for a different random market)."""
    _, X = clean_dataset(6, 1500, seed=777)
    model, sc, meta = load_artifacts(DEFAULT_DIR)
    mse = Scorer(model, sc).mse_batch(X)
    assert (mse > meta["val_mse_percentiles"]["p99"]).mean() < 0.03


def test_micro_batched_scoring_matches_one_by_one():
    """score_batch (features in order, one forward pass per chunk) must give
    the same MSEs as observe()/score() per event, for any chunk size."""
    events = market_sim.simulate(n_symbols=2, n_ticks=400, seed=21, anomaly_prob=0.02)
    stream = [("trades" if e["type"] == "trade" else "order_events", e) for e in events]
    ref_scorer = Scorer.from_artifacts(DEFAULT_DIR)
    ref = []
    for kind, msg in stream:
        if kind == "order_events":
            ref_scorer.extractor.observe(msg)
        else:
            ref.append(ref_scorer.score(msg))
    for max_batch in (1, 7, 256):
        s = Scorer.from_artifacts(DEFAULT_DIR)
        calls = []
        got = s.score_batch(stream, max_batch=max_batch, on_forward=lambda n, t: calls.append(n))
        assert [t for t, _ in got] == [m for k, m in stream if k == "trades"]
        np.testing.assert_allclose([m for _, m in got], ref, rtol=1e-5, atol=1e-7)
        assert max(calls) <= max_batch and sum(calls) == len(ref)
