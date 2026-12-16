"""
Saving/loading the trained model bundle, and the one scoring path shared by
the live service and the offline evaluation (features -> scale -> MSE).

Bundle layout (ml_service/artifacts/):
  model.pt       autoencoder state_dict
  scaler.json    RobustScaler parameters
  metadata.json  version, feature order, training config + stats
"""
import json
import time
import logging
import os

import numpy as np
import torch

from autoencoder import TradeAutoencoder
from features import FEATURE_NAMES, FeatureExtractor
from scaler import RobustScaler

ARTIFACT_VERSION = 1
DEFAULT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "artifacts")

log = logging.getLogger(__name__)


def save_artifacts(model, scaler, metadata, out_dir=DEFAULT_DIR):
    os.makedirs(out_dir, exist_ok=True)
    torch.save(model.state_dict(), os.path.join(out_dir, "model.pt"))
    with open(os.path.join(out_dir, "scaler.json"), "w") as f:
        json.dump(scaler.to_dict(), f, indent=2)
    meta = {"version": ARTIFACT_VERSION, "feature_names": list(FEATURE_NAMES), **metadata}
    with open(os.path.join(out_dir, "metadata.json"), "w") as f:
        json.dump(meta, f, indent=2)


def load_artifacts(in_dir=DEFAULT_DIR):
    """Returns (model, scaler, metadata). Raises FileNotFoundError if the
    bundle is missing and ValueError if it doesn't match this code."""
    with open(os.path.join(in_dir, "metadata.json")) as f:
        meta = json.load(f)
    if meta.get("version") != ARTIFACT_VERSION:
        raise ValueError(f"artifact version {meta.get('version')} != expected {ARTIFACT_VERSION}")
    if tuple(meta.get("feature_names", ())) != FEATURE_NAMES:
        raise ValueError("artifact feature order does not match features.FEATURE_NAMES; retrain")
    with open(os.path.join(in_dir, "scaler.json")) as f:
        scaler = RobustScaler.from_dict(json.load(f))
    model = TradeAutoencoder(len(FEATURE_NAMES))
    model.load_state_dict(torch.load(os.path.join(in_dir, "model.pt"), weights_only=True))
    model.eval()
    return model, scaler, meta


class Scorer:
    """trade dict -> reconstruction MSE, using the exact transform chain the
    model was trained with."""

    def __init__(self, model, scaler, trained=True, static_cutoff=None):
        self.model = model.eval()
        self.scaler = scaler
        self.trained = trained
        # p99 of held-out clean MSE; None for an untrained model
        self.static_cutoff = static_cutoff
        self.extractor = FeatureExtractor()

    @classmethod
    def from_artifacts(cls, in_dir=DEFAULT_DIR):
        try:
            model, scaler, meta = load_artifacts(in_dir)
            log.info(f"loaded trained model from {in_dir} (trained_at={meta.get('trained_at')})")
            return cls(model, scaler, trained=True,
                       static_cutoff=meta.get("val_mse_percentiles", {}).get("p99"))
        except (FileNotFoundError, ValueError) as e:
            log.warning("=" * 70)
            log.warning(f"NO USABLE TRAINED MODEL in {in_dir}: {e}")
            log.warning("Falling back to RANDOM weights + identity scaling. Anomaly scores")
            log.warning("are NOT meaningful. Run `python ml_service/train.py` to fix.")
            log.warning("=" * 70)
            return cls(TradeAutoencoder(len(FEATURE_NAMES)), RobustScaler.identity(len(FEATURE_NAMES)),
                       trained=False)

    def mse_batch(self, raw_features):
        """raw (unscaled) feature matrix -> per-row MSE."""
        x = torch.from_numpy(self.scaler.transform(np.atleast_2d(raw_features)))
        with torch.no_grad():
            return self.model.reconstruction_error(x).numpy()

    def score(self, trade):
        vec = self.extractor.extract(trade)
        return float(self.mse_batch(vec)[0])

    def score_batch(self, events, max_batch=256, on_forward=None):
        """Micro-batched scoring of a seq-ordered run of engine events.

        events: iterable of (stream, msg) with stream "trades" or
        "order_events". Feature extraction is stateful, so it runs one event
        at a time in the given order (order events update the per-trader
        state, trades read it); only the model forward pass is batched, in
        chunks of at most `max_batch` trades. Returns [(trade, mse)] in
        order -- identical to calling observe()/score() one by one.

        on_forward(n_rows, seconds) is called after each forward pass.
        """
        trades, vecs = [], []
        for stream, msg in events:
            if stream == "order_events":
                self.extractor.observe(msg)
            else:
                trades.append(msg)
                vecs.append(self.extractor.extract(msg))
        mses = []
        for i in range(0, len(vecs), max_batch):
            chunk = np.stack(vecs[i:i + max_batch])
            t0 = time.perf_counter()
            mses.extend(float(m) for m in self.mse_batch(chunk))
            if on_forward:
                on_forward(len(chunk), time.perf_counter() - t0)
        return list(zip(trades, mses))
