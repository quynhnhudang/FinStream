"""
Differential test: the C++ engine (via the replay harness) and the Python
reference engine (data_gen/market_sim.py) must emit identical event streams
for the same simulated order flow -- including cancels, modifies, rejects,
and all injected anomaly types.

  cd engine && python -m pytest -q test_differential.py

Builds ./replay with $CXX (default c++) into a temp dir if REPLAY_BIN is
not set.
"""
import json
import os
import subprocess
import sys
import tempfile

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "data_gen"))
import market_sim  # noqa: E402

LABEL_KEYS = ("label", "anomaly_type", "event")


@pytest.fixture(scope="module")
def replay_bin():
    if os.getenv("REPLAY_BIN"):
        return os.environ["REPLAY_BIN"]
    out = os.path.join(tempfile.mkdtemp(), "replay")
    cxx = os.getenv("CXX", "c++")
    subprocess.run([cxx, "-std=c++17", "-O2", "-I", HERE, os.path.join(HERE, "replay.cpp"),
                    "-o", out], check=True)
    return out


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_cpp_engine_matches_python_reference(replay_bin, seed):
    events, orders = market_sim.simulate(n_symbols=4, n_ticks=1500, seed=seed,
                                         anomaly_prob=0.02, return_orders=True)
    stdin = "\n".join(json.dumps(o) for o in orders) + "\n"
    proc = subprocess.run([replay_bin], input=stdin, capture_output=True, text=True, check=True)
    cpp = [json.loads(line) for line in proc.stdout.splitlines()]
    py = [{k: v for k, v in e.items() if k not in LABEL_KEYS} for e in events]

    kinds = {e["type"] for e in py}
    assert {"ack", "trade", "cancel", "modify", "reject"} <= kinds, kinds  # all paths exercised
    assert len(cpp) == len(py), (len(cpp), len(py))
    for i, (a, b) in enumerate(zip(cpp, py)):
        assert a == b, f"event {i} differs:\n  C++: {a}\n  py:  {b}"
