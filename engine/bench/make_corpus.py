"""Write a deterministic corpus of wire order messages (JSON lines) from the
market simulator, for bench_parse and replay timing (docs/benchmarks.md).

  python engine/bench/make_corpus.py OUT.jsonl --symbols 8 --ticks 20000 --seed 11 [--limit N]
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "data_gen"))
import market_sim  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("out")
ap.add_argument("--symbols", type=int, default=8)
ap.add_argument("--ticks", type=int, default=20000)
ap.add_argument("--seed", type=int, default=11)
ap.add_argument("--anomaly-prob", type=float, default=0.01)
ap.add_argument("--limit", type=int, default=None, help="keep only the first N orders")
a = ap.parse_args()

_, orders = market_sim.simulate(n_symbols=a.symbols, n_ticks=a.ticks, seed=a.seed,
                                anomaly_prob=a.anomaly_prob, return_orders=True)
orders = orders[: a.limit] if a.limit else orders
with open(a.out, "w") as f:
    for o in orders:
        f.write(json.dumps(o) + "\n")
print(f"wrote {len(orders)} orders to {a.out}")
