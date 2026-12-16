# FinStream — High-Frequency Trade Reconciliation

Trading sim + anomaly detection: C++ matching engine, PyTorch autoencoder,
Merton jump-diffusion data generator, React/Canvas dashboard, Docker Compose
for the plumbing (Redis + Postgres).

```
 data_gen (Python)          engine (C++)              ml_service (Python)          frontend (React)
 jump-diffusion price   →   ingest → match →      →    feature extraction    →     candlesticks
 path -> order flow          publish threads           + robust scaler             + MSE/threshold strip
 (market_sim.py)             (SPSC queues), flat       + trained autoencoder       + anomaly feed
                             price-time book
    │                             │                    + EMA threshold                  ▲
    └──────────► Redis "orders" ──┘                          │                          │
          new/cancel/modify      Redis "trades" ◄────────────┤                          │
          + trader id            Redis "order_events" ◄──────┘                          │
                                 (ack/cancel/modify/reject)  └── WebSocket :8765 ────────┘
                                                             └── Postgres (anomaly log)
```

### Wire format

Orders (`orders` channel). `type` defaults to `new` and `trader` to 0;
for `modify`, `quantity` is the new *open* quantity:
```json
{"type":"new",   "id":1, "symbol":"AAPL", "side":"buy", "price":"150.25", "quantity":10, "trader":7}
{"type":"cancel","seq":43,"id":1, "symbol":"AAPL", "trader":7}
{"type":"modify","id":1, "symbol":"AAPL", "price":"150.20", "quantity":5, "trader":7}
```
Engine output. Trades go on `trades`, everything else on `order_events`.
Per message the order is: new → `ack`, trades…; modify → `modify`,
trades…; cancel → `cancel`; anything invalid → `reject`
(`unknown_order`, `duplicate_id`, `invalid_order`, `pool_exhausted`,
`price_out_of_range`). Every event carries `seq`, which increases by
exactly 1 per event the engine emits, across both channels. A consumer can
use it to detect gaps and drop duplicates:
```json
{"type":"trade","seq":42,"symbol":"AAPL","price":150.25,"quantity":4,"resting_order_id":1,"incoming_order_id":2,
 "resting_trader":7,"incoming_trader":9,"side":"buy","timestamp":1700000000000}
{"type":"ack","seq":41,"id":2,"symbol":"AAPL","trader":9,"side":"buy","price":150.25,"quantity":4,"timestamp":...}
{"type":"cancel","seq":43,"id":1,"symbol":"AAPL","trader":7,"side":"sell","remaining":6,"timestamp":...}
{"type":"modify","seq":44,"id":1,"symbol":"AAPL","trader":7,"side":"sell","price":150.30,"quantity":6,"priority_kept":false,"timestamp":...}
{"type":"reject","seq":45,"id":5,"symbol":"AAPL","reason":"unknown_order","timestamp":...}
```
Modify keeps time priority only when the price is unchanged and the
quantity doesn't increase. Otherwise the order is re-entered at the back of
its new level, and may match immediately.

Parsing is strict. A message must be exactly one JSON object; `id` must be
a positive integer; `price` must be > 0 and on the $0.01 grid (a string such
as `"150.25"`, or a JSON number); `symbol` is 1–15 characters from
`[A-Za-z0-9._-]`. Anything else is dropped and counted as `malformed` in
the engine's log (it has no id to reject). Prices outside
`ENGINE_MIN_PRICE`..`ENGINE_MAX_PRICE` (defaults 0.01 and 2000.00) are
rejected with `price_out_of_range`.

## Layout

- `engine/` — C++17 matching engine, built with CMake (`CMakeLists.txt`
  fetches nlohmann/json).
  - `OrderBook.h` — price-time priority book. Price levels sit in a flat
    per-tick array with occupancy bitmaps, so best bid/ask is O(1) and the
    next level is found with a bit scan. Orders are pooled and kept in
    intrusive FIFO lists, with an open-addressing id index for
    cancel/modify. When the pool is exhausted the order is rejected instead
    of crashing.
  - `Engine.h` — transport-independent core: one book per symbol, message →
    events, `seq` numbering. It reuses one fill buffer, so the matching
    path doesn't allocate in steady state (a symbol's book is allocated
    once, when the symbol is first seen).
  - `Protocol.h` — strict parsing (nlohmann/json SAX handler into a
    fixed-size `InMsg`) and serialization. `OutEvent.h` — fixed-size event
    record passed from the matching thread to the publisher.
  - `main.cpp` — Redis process with three threads: ingest (SUBSCRIBE +
    parse), matching, and publish (pipelined PUBLISH), connected by SPSC
    queues. Logs stats every 5s. `replay.cpp` — the same parser + engine
    over stdin/stdout (JSON lines), used for differential testing and
    end-to-end timing.
  - `SPSCQueue.h`, `MemoryPool.h`, `RedisClient.h` (raw RESP over TCP,
    pipelining).
  - `bench/` — order-book and parser benchmarks, plus the old `std::map`
    book kept as a baseline. `fuzz/` — protocol fuzzer with a DOM-parser
    oracle.
- `data_gen/` — `market_sim.py` is the single source of simulated order flow.
  Jump-diffusion fair value; 20 market makers who rest, cancel and reprice;
  40 takers; labeled anomaly injection (fat-finger, off-market, flash-crash,
  spoofing, wash trading). It also contains `MatchingEngine`, a Python mirror
  of the C++ engine. `generator.py` publishes the flow to Redis and can write
  ground-truth labels to a side file (`LABELS_FILE`).
- `ml_service/`
  - `features.py` — 24 features per trade. 16 are scale-free price/size
    features (log returns, robust z-scores, sweep depth), windowed per
    aggressor order. 8 are order-level features from `order_events`
    (self-trade flag, resting-order age, per-trader cancel-to-trade and
    order-to-trade ratios, open quantity on the opposite side).
  - `scaler.py` — robust (median/IQR) scaler, clipped at ±20, JSON-serializable.
  - `autoencoder.py` — 24-16-8-4-2 encoder (mirrored decoder) + EMA threshold.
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
- `scripts/e2e_local.sh` — local end-to-end smoke test (no Docker); scores
  the live run against the generator's labels with `scripts/live_eval.py`.
- `docs/evaluation.md` — detector evaluation (generated).

## Model: training and evaluation

```bash
python3.12 -m venv .venv
.venv/bin/pip install --extra-index-url https://download.pytorch.org/whl/cpu \
  -r ml_service/requirements.txt -r ml_service/requirements-dev.txt

.venv/bin/python ml_service/train.py      # ~100s on an M-series laptop
.venv/bin/python ml_service/evaluate.py   # ~90s; writes docs/evaluation.md + docs/pr_curves.png
```

`train.py` simulates 32 symbols x 4000 ticks of clean flow. Each symbol has
its own tick interval, log-uniform in 0.05–0.5s, because the order-level
features decay in wall-clock time and activity rate matters. It holds out
whole symbols (15%) for validation, fits the scaler on the training symbols
only, trains with Adam + early stopping on validation MSE (fixed seeds), and
writes `ml_service/artifacts/`. The p99 of validation MSE is stored as the
calibrated static cutoff. The service loads that bundle at startup; if
it is missing or doesn't match the current feature list, it logs a loud
warning and runs with random weights (every broadcast message carries
`model_trained: true|false`).

`evaluate.py` injects anomalies into fresh simulated streams (3 seeds). It
compares the autoencoder (with the EMA threshold and with the static p99
cutoff) against a random-weights autoencoder, a rolling z-score, an
IsolationForest and a "scaled L2 distance" baseline (distance from the
training median, no model). Results are in
[docs/evaluation.md](docs/evaluation.md); that file has the current
numbers. Headline as of the last run:
- The trained autoencoder has the best PR-AUC of all methods. It is the only
  one that reliably catches **spoofing** (event recall ~1.0, vs ~0.06 for
  scaled L2 and ~0.2 for IsolationForest). Spoofing is a *combination*
  signal: a normal-looking trade by someone holding a large order on the
  other side. A distance-from-median score cannot see combinations.
- For the other types, the scaled-L2 baseline is about as good, and at its
  own p99 cutoff it has the better overall F1. Much of the detection power
  comes from the feature design and robust scaling.
- **Off-market** orders are mostly missed (event recall ~0.1–0.2): their
  fills usually print at the *resting* order's normal price, so there is
  little to see at the trade level.

Feature design choices that mattered (each found by diagnosing a failure in
evaluation, not by tuning on the test set):
- **Scale-free features.** Raw price/moving averages tied the model to price
  levels; replaced by log returns and ratios.
- **History per aggressor order, not per fill.** One order sweeping 200
  resting orders prints 200 fills. Windowed per fill, that flooded the
  history and made the normal trades afterwards look anomalous.
- **Median/MAD instead of mean/std** in the windows. One off-market print
  otherwise inflates "volatility" for the next 300 orders.
- **Count-based cancel ratio, clipped scaled features.** A quantity-based
  ratio let one cancelled fat-finger remainder make an ordinary trader look
  like a spoofer for minutes. Unclipped, a rare feature with a tiny scale
  could dominate the MSE.
- **Hold out whole symbols for validation, and vary activity rate.** A
  time-ordered tail split validated only on steady state, so the p99 cutoff
  was ~3x too tight on fresh streams.

## Anomaly threshold

Each symbol gets an `EMAThreshold`: flag when MSE > EMA mean + k * EMA std.
Flagged points are kept out of the baseline, so a burst can't hide itself.
They do get blended in, slowly and winsorized, once a streak of flags is both
long (`EMA_ADAPT_AFTER` points) *and* sustained in time
(`EMA_ADAPT_MIN_SECONDS`). That lets a genuine regime shift stop alarming
eventually. The time condition matters: one fat-finger order sweeping the
book prints hundreds of flagged fills within a millisecond. On the Phase 2
simulator, which had no cancels and therefore deep stale books and huge
sweeps, a count-only rule mistook those sweeps for regime changes and
dropped F1 from 0.61 to 0.40. With cancels the books stay shallow, sweeps no
longer reach 50 fills, and the current ablation in `docs/evaluation.md`
shows the three variants as identical.

During a symbol's warm-up (`EMA_WARMUP` points) the service uses the
trained model's calibrated static cutoff instead of not flagging at all.

| env var | default | meaning |
|---|---|---|
| `EMA_ALPHA` | 0.05 | baseline update rate on normal points |
| `EMA_WARMUP` | 30 | points per symbol before the EMA cutoff is used (static cutoff before that) |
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

cmake -S engine -B engine/build -DCMAKE_BUILD_TYPE=Release   # needs CMake >= 3.20 + network (fetches nlohmann/json)
cmake --build engine/build -j
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 ./engine/build/engine     # optional: ENGINE_MIN_PRICE / ENGINE_MAX_PRICE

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
most trades involve an injected order and the feed is all alarms), `SEED`,
`LABELS_FILE` (write ground truth for injected orders as JSON lines).

`scripts/e2e_local.sh` prints the live run scored against those labels, e.g.
`{"trades": 3408, "labeled_trades": 17, "flagged": 293, "precision": 0.027,
"recall": 0.471, "event_recall": {"fat_finger": "1/1", "off_market": "1/2",
"spoofing": "1/1", "wash_trading": "1/1"}}` (one 50s run, so only a handful
of events). At the demo anomaly rate, precision is low: the EMA threshold
flags ~8% of trades while only ~0.5% are anomalous.

## Tests

```bash
cmake -S engine -B engine/build -DCMAKE_BUILD_TYPE=Release && cmake --build engine/build -j
(cd engine/build && ctest --output-on-failure)   # book unit + randomized differential vs naive book,
                                                 # SPSC stress, 300k-input protocol fuzz
.venv/bin/python -m pytest -q engine/test_differential.py   # C++ engine == Python mirror, event for event
REDIS_PORT=6390 ./engine/build/test_redis_client            # needs a live redis on that port
cd ml_service && ../.venv/bin/python -m pytest -q
cd frontend && npm install && npx vitest run
```

Sanitizers: configure with `-DFINSTREAM_SANITIZE=address,undefined` or
`-DFINSTREAM_SANITIZE=thread`. On macOS 26 with Apple clang 17, ASan and
TSan don't work natively (ASan hangs at startup, TSan segfaults, even on an
empty program), so they were run in a `gcc:13-bookworm` Linux container.
See [docs/benchmarks.md](docs/benchmarks.md#sanitizers) for the commands
and results.

## Performance

Measured on an Apple M5 laptop. Commands, per-run spread and caveats are in
[docs/benchmarks.md](docs/benchmarks.md):

- Order book only, 5M mixed new/cancel/modify ops: **~88M ops/s** (~11 ns/op),
  vs ~22M ops/s for the previous `std::map` book (≈4×, identical fills).
- Parser: ~520 ns/message (nlohmann SAX), vs ~700 ns for the old hand-rolled
  scanner and ~1100 ns for nlohmann's DOM API.
- Replay (parse + match + serialize, one thread, 530k orders): ~900k
  orders/s, vs ~320k before.
- Not measured: the networked engine's throughput through Redis.

## Limitations

- All data is synthetic. Evaluation numbers measure separation of *these*
  injected anomalies from *this* simulator's normal flow, not real markets.
- Anomaly labels are "trade involves an injected order", so some labeled
  trades are indistinguishable at the trade level (e.g. the first fill of an
  off-market order prints at the resting order's normal price). The
  evaluation also reports per-event recall for this reason.
- Only trades are scored. Order events feed the per-trader features, but a
  spoof order that is placed and cancelled without its owner ever trading is
  not flagged on its own.
- Wash trading is modeled as the *same* trader id on both sides. Collusion
  across accounts is out of scope.
- The EMA threshold's operating point is worse than the static p99 cutoff
  (F1 ~0.48 vs ~0.66 in evaluation), and live it flags ~8% of trades. A
  static cutoff cannot adapt to a regime change, though, so the service
  keeps the EMA.
- On pool exhaustion (65,536 resting orders per symbol) new resting orders
  are rejected with `pool_exhausted`. The engine no longer crashes, but those
  orders are dropped.
- Engine has no persistence: the order book starts flat on restart.
- The price grid is fixed per process (`ENGINE_MIN_PRICE`..`ENGINE_MAX_PRICE`,
  one 24-byte level per cent per side). At the defaults that is about
  9.6 MB of levels plus a 4 MB order pool per symbol, allocated when the
  symbol is first seen. Orders outside the range are rejected, not queued.
- Malformed messages are dropped (counted in the log), not answered with a
  reject: without a parsed id there is nothing to address the reject to.
- Docker Compose as a whole has not been run in this change. The engine
  image was built with `docker build`, and the local pipeline was verified
  with `scripts/e2e_local.sh`.
