# FinStream — High-Frequency Trade Reconciliation

Trading sim + anomaly detection: C++ matching engine, PyTorch autoencoder,
Merton jump-diffusion data generator, React/Canvas dashboard, Docker Compose
for the plumbing (Redis + Postgres).

```
 data_gen (Python)          engine (C++)              ml_service (Python)          frontend (React)
 jump-diffusion price   →   SPSC queue + pool     →    feature extraction    →     candlesticks
 path -> order flow          + price-time              + robust scaler             + MSE/threshold strip
 (market_sim.py)             priority matching         + trained autoencoder       + anomaly feed
    │                             │                    + EMA threshold                  ▲
    └──────────► Redis "orders" ──┘                          │                          │
                       Redis "trades" ◄──────────────────────┘                          │
                                                             └── WebSocket :8765 ────────┘
                                                             └── Postgres (anomaly log)
```

## Layout

- `engine/` — C++ matching engine. SPSC queue, memory pool, price-time
  priority order book, a small hand-rolled Redis client (raw RESP over TCP).
- `data_gen/` — `market_sim.py` is the single source of simulated order flow:
  Merton jump-diffusion fair value → maker/taker orders, labeled anomaly
  injection (fat-finger, off-market, flash-crash), and a pure-Python reference
  matcher with the engine's semantics. `generator.py` publishes that flow to
  Redis; the training scripts use the same module offline.
- `ml_service/`
  - `features.py` — 16 scale-free features per trade (log returns, robust
    z-scores, sweep depth), windowed per aggressor order (see below).
  - `scaler.py` — robust (median/IQR) scaler, JSON-serializable.
  - `autoencoder.py` — 16-8-4-2-4-8-16 autoencoder + EMA dynamic threshold.
  - `artifacts.py` — save/load the model bundle; `Scorer` is the one scoring
    path (features → scaler → MSE) shared by the service and the evaluation.
  - `train.py`, `evaluate.py`, `dataset.py` — offline training/evaluation.
  - `artifacts/` — the committed trained bundle (`model.pt`, `scaler.json`,
    `metadata.json`).
  - `service.py` — Redis subscriber → scoring → WebSocket broadcast →
    Postgres logging.
- `frontend/` — React dashboard, canvas-rendered candles + volume + an
  MSE/threshold strip, WebSocket client with throttled updates.
- `db/init.sql` — Postgres schema for the anomaly log.
- `scripts/e2e_local.sh` — local end-to-end smoke test (no Docker).
- `docs/evaluation.md` — detector evaluation (generated).

## Model: training and evaluation

```bash
python3.12 -m venv .venv
.venv/bin/pip install --extra-index-url https://download.pytorch.org/whl/cpu \
  -r ml_service/requirements.txt -r ml_service/requirements-dev.txt

.venv/bin/python ml_service/train.py      # ~45s on an M-series laptop
.venv/bin/python ml_service/evaluate.py   # ~60s; writes docs/evaluation.md + docs/pr_curves.png
```

`train.py` simulates 32 symbols x 4000 ticks of clean flow (~205k trades),
splits it time-ordered 85/15, fits the scaler on the training part only,
trains with Adam + early stopping on validation MSE (fixed seeds), and
writes `ml_service/artifacts/`. The service loads that bundle at startup; if
it is missing or doesn't match the current feature list, it logs a loud
warning and runs with random weights (every broadcast message carries
`model_trained: true|false`).

`evaluate.py` injects anomalies into fresh simulated streams (3 seeds) and
compares the autoencoder (with the EMA threshold and with a static p99
cutoff) against a random-weights autoencoder, a rolling z-score, an
IsolationForest and a "scaled L2 distance" baseline. Results:
[docs/evaluation.md](docs/evaluation.md). Headline (see that file for the
current numbers): the trained model's PR-AUC is clearly above the
rolling z-score and above the untrained model, but only marginally above
IsolationForest and the scaled-L2 baseline. Most of the detection power
comes from the feature design and robust scaling, not from the autoencoder
itself.

Feature design choices that mattered (each found by diagnosing a failure in
evaluation, not by tuning on the test set):
- **Scale-free features.** Raw price/moving averages tied the model to price
  levels; replaced by log returns and ratios.
- **History per aggressor order, not per fill.** One order sweeping 200
  resting orders prints 200 fills. Windowed per fill, that flooded the
  history and made the normal trades afterwards look anomalous.
- **Median/MAD instead of mean/std** in the windows. One off-market print
  otherwise inflates "volatility" for the next 300 orders.

## Anomaly threshold

Each symbol gets an `EMAThreshold`: flag when MSE > EMA mean + k * EMA std.
Flagged points are kept out of the baseline, so a burst can't hide itself.
They do get blended in, slowly and winsorized, once a streak of flags is both
long (`EMA_ADAPT_AFTER` points) *and* sustained in time
(`EMA_ADAPT_MIN_SECONDS`). That lets a genuine regime shift stop alarming
eventually. The time condition matters: one fat-finger order sweeping the
book prints hundreds of flagged fills within a millisecond. With a count-only
rule that looked like a regime change and dropped F1 from 0.61 to 0.40 (see
the ablation in `docs/evaluation.md`).

| env var | default | meaning |
|---|---|---|
| `EMA_ALPHA` | 0.05 | baseline update rate on normal points |
| `EMA_WARMUP` | 30 | points per symbol before anything can be flagged |
| `EMA_K` | 3.0 | threshold = mean + k * std |
| `EMA_ADAPT_AFTER` | 50 | consecutive flags before the slow blend starts |
| `EMA_ADAPT_MIN_SECONDS` | 10 | ...and the streak must have lasted this long |
| `EMA_ADAPT_ALPHA` | 0.01 | blend rate for flagged points after that |
| `EMA_LOG_SPACE` | false | track log(MSE) instead of MSE |

`EMA_LOG_SPACE=true` is available but off by default: on a dev seed it
flagged only ~2% of trades with recall ~0.06.

## Running it

Docker (once you've got a daemon running locally):
```bash
docker compose up --build
```
Dashboard at http://localhost:3000, ML service WebSocket at :8765, Postgres
at :5432, Redis at :6379.

Without Docker (macOS/Linux):
```bash
redis-server --daemonize yes --port 6379
# create a `finstream` db, run db/init.sql against it

cd engine && c++ -std=c++17 -O2 -pthread main.cpp -o engine
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 ./engine

cd ml_service
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 WS_PORT=8765 \
  DATABASE_URL=postgresql://user:pass@localhost:5432/finstream \
  ../.venv/bin/python service.py

cd data_gen
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 SYMBOLS=AAPL,MSFT,TSLA ../.venv/bin/python generator.py

cd frontend && npm install && npm run dev
```

Or run the whole backend once, on spare ports, with a check at the end:
```bash
scripts/e2e_local.sh    # starts its own redis :6390 + postgres :5440, ~45s
```

Generator env: `SYMBOLS`, `TICK_INTERVAL_S` (0.2), `INJECT_ANOMALIES`
(true), `ANOMALY_PROB` (0.005 per symbol per tick; it was 0.03, at which
~70% of trades involve an injected order and the feed is all alarms),
`SEED`.

## Tests

```bash
cd engine && c++ -std=c++17 -O2 -pthread test_orderbook.cpp -o /tmp/test_orderbook && /tmp/test_orderbook
cd ml_service && ../.venv/bin/python -m pytest -q
cd frontend && npm install && npx vitest run
```

## Limitations

- All data is synthetic. Evaluation numbers measure separation of *these*
  injected anomalies from *this* simulator's normal flow, not real markets.
- Anomaly labels are "trade involves an injected order", so some labeled
  trades are indistinguishable at the trade level (e.g. the first fill of an
  off-market order prints at the resting order's normal price). The
  evaluation also reports per-event recall for this reason.
- Features only see executed trades: no cancels, no trader identity.
  Spoofing and wash trading can't be detected yet.
- The engine does not support cancels yet, so the live generator drops the
  cancel messages the simulator emits for injected orders. Live, an injected
  order's remainder stays on the book until it is consumed, unlike in the
  training/evaluation simulation.
- Maker leftovers are never cancelled either, so the engine's book grows
  without bound. Each symbol's pool holds 65,536 resting orders; when it is
  exhausted the engine throws and terminates.
- The EMA threshold's operating point is worse than a static cutoff at the
  p99 of clean validation MSE (F1 ~0.64 vs ~0.79 in evaluation). A static
  cutoff cannot adapt to a regime change, though, so the service keeps
  the EMA.
- Engine has no persistence: the order book starts flat on restart.
- Docker Compose has not been run through a Docker daemon in this change.
  The local pipeline was verified with `scripts/e2e_local.sh`.
