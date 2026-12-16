"""
Inference latency/throughput vs micro-batch size, for the committed model.

Times Scorer.mse_batch (scaling + autoencoder forward + MSE; the part that
ml_service batches) on real feature vectors from simulated trades. Feature
extraction is excluded: it runs once per event regardless of batching (its
cost is timed separately below). Reports per-batch latency p50/p99 and
trades/s for each batch size.

  python ml_service/bench_inference.py [--threads N] [--seconds 2]
"""
import argparse
import platform
import time

import numpy as np
import torch

from artifacts import DEFAULT_DIR, Scorer
from dataset import featurize, market_sim

ap = argparse.ArgumentParser()
ap.add_argument("--threads", type=int, default=None, help="torch intra-op threads (default: torch's choice)")
ap.add_argument("--seconds", type=float, default=2.0, help="time budget per batch size")
ap.add_argument("--sizes", default="1,8,32,128,256,512")
a = ap.parse_args()
if a.threads:
    torch.set_num_threads(a.threads)

scorer = Scorer.from_artifacts(DEFAULT_DIR)
events = market_sim.simulate(n_symbols=4, n_ticks=3000, seed=31, anomaly_prob=0.01)
t0 = time.perf_counter()
trades, X = featurize(events)
feat_s = time.perf_counter() - t0
X = np.asarray(X, dtype=np.float32)
print(f"torch {torch.__version__}, threads={torch.get_num_threads()}, python {platform.python_version()}, "
      f"{platform.machine()} {platform.system()} {platform.release()}")
print(f"feature extraction: {len(events)} events -> {len(trades)} trades in {feat_s:.2f}s "
      f"({feat_s / len(trades) * 1e6:.1f} us/trade, all events included)\n")
print("| batch | p50 latency / batch | p99 latency / batch | p50 per trade | trades/s |")
print("|---|---|---|---|---|")
rng = np.random.default_rng(0)
for size in [int(s) for s in a.sizes.split(",")]:
    for _ in range(20):   # warm-up
        scorer.mse_batch(X[:size])
    lat, n_rows, deadline = [], 0, time.perf_counter() + a.seconds
    while time.perf_counter() < deadline:
        start = int(rng.integers(0, len(X) - size))
        t = time.perf_counter()
        scorer.mse_batch(X[start:start + size])
        lat.append(time.perf_counter() - t)
        n_rows += size
    lat = np.array(lat)
    p50, p99 = np.percentile(lat, 50), np.percentile(lat, 99)
    print(f"| {size} | {p50 * 1e3:.3f} ms | {p99 * 1e3:.3f} ms | {p50 / size * 1e6:.1f} us | "
          f"{n_rows / lat.sum():,.0f} |")

# End to end, as ml_service runs it: Scorer.score_batch over the same event
# stream (features in order + batched forward passes), fresh state per run.
print("\n| end-to-end score_batch | wall time | trades/s |")
print("|---|---|---|")
stream = [("trades" if e["type"] == "trade" else "order_events", e) for e in events]
for max_batch in (1, 256):
    best = None
    for _ in range(3):
        s = Scorer.from_artifacts(DEFAULT_DIR)
        t = time.perf_counter()
        n = len(s.score_batch(stream, max_batch=max_batch))
        dt = time.perf_counter() - t
        best = dt if best is None else min(best, dt)
    print(f"| max_batch={max_batch} | {best:.2f} s (best of 3) | {n / best:,.0f} |")
