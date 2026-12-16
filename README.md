# FinStream — High-Frequency Trade Reconciliation

Trading sim + anomaly detection: C++ matching engine, PyTorch autoencoder,
Merton jump-diffusion data generator, React/Canvas dashboard. Docker Compose
runs the whole stack: Redis Streams, Postgres, Prometheus and Grafana.

```
 data_gen (Python)          engine (C++)              ml_service (Python)          frontend (React)
 jump-diffusion price   →   ingest → match →      →    feature extraction    →     candles + tooltips
 path -> order flow          publish threads           + robust scaler             + MSE/threshold strip
 (market_sim.py)             (SPSC queues), flat       + trained autoencoder       + depth ladder, tape
                             price-time book           + EMA threshold             + per-symbol rates
    │                             │                    + depth books (depth.py)    + history (REST)
    │                             │                                                     ▲
    └──► stream "orders" ─────────┘                          │                          │
          new/cancel/modify      stream "trades" ◄───────────┤                          │
          + trader id            stream "order_events" ◄─────┘                          │
                                 (ack/cancel/modify/reject)  └── WebSocket :8765 ────────┘
                                                             ├── REST :8080 /api/anomalies
                                                             └── Postgres (anomaly log)
 engine :9100/metrics ─┐
 ml_service :8080/metrics ─┴──► Prometheus :9090 ──► Grafana :3001 (provisioned dashboard)
```

### Wire format

All three are Redis **streams** (each entry has one field, `data`, holding the
JSON), read through consumer groups: see [Delivery guarantees](#delivery-guarantees).

Orders (`orders` stream). `type` defaults to `new` and `trader` to 0;
for `modify`, `quantity` is the new *open* quantity:
```json
{"type":"new",   "id":1, "symbol":"AAPL", "side":"buy", "price":"150.25", "quantity":10, "trader":7}
{"type":"cancel","id":1, "symbol":"AAPL", "trader":7}
{"type":"modify","id":1, "symbol":"AAPL", "price":"150.20", "quantity":5, "trader":7}
```
Engine output. Trades go on `trades`, everything else on `order_events`.
Per message the order is: new → `ack`, trades…; modify → `modify`,
trades…; cancel → `cancel`; anything invalid → `reject`
(`unknown_order`, `duplicate_id`, `invalid_order`, `pool_exhausted`,
`price_out_of_range`). Every event carries `seq`, which increases by
exactly 1 per event the engine emits, across both streams. A consumer can
use it to detect gaps and drop duplicates. `timestamp` is the engine's
clock: the order's `ts` if it has one, else the millisecond part of the
input stream entry id:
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

ml_service → dashboard (WebSocket, `?token=` when `WS_AUTH_TOKEN` is set).
Each scored trade is the engine trade plus the model's verdict; `depth` is
the top `DEPTH_LEVELS` of a symbol's book, rebuilt from the engine events
(`ml_service/depth.py`), sent at most every `DEPTH_INTERVAL_S` for symbols
that changed, and for every symbol when a client connects:
```json
{"type":"trade","seq":42,"symbol":"AAPL","price":150.25,"quantity":4,"side":"buy","timestamp":1700000000000,
 "mse":0.31,"threshold":0.62,"is_anomaly":false,"model_trained":true,"resting_order_id":1,"incoming_order_id":2,
 "resting_trader":7,"incoming_trader":9}
{"type":"depth","symbol":"AAPL","seq":57,"bids":[[150.24,300],[150.23,120]],"asks":[[150.26,80]]}
```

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
  - `main.cpp` — Redis process with three threads: ingest (XREADGROUP +
    parse), matching, and publish (pipelined XADD, then XACK), connected by SPSC
    queues. Logs stats every 5s. `replay.cpp` — the same parser + engine
    over stdin/stdout (JSON lines), used for differential testing and
    end-to-end timing.
  - `SPSCQueue.h`, `MemoryPool.h`, `RedisClient.h` (raw RESP over TCP,
    pipelining), `Streams.h` (stream ids, consumer-group helpers).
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
  - `service.py` — stream consumer → micro-batched scoring → WebSocket
    broadcast → Postgres logging. `streams.py` — consumer-group reader with
    pending recovery, seq de-duplication and seq-ordered merging of the two
    streams. `api.py` — REST, health and metrics (aiohttp). `db.py` —
    anomaly writer with retry/backoff, and the REST query builder.
    `metrics.py` — Prometheus metrics. `bench_inference.py` — inference
    latency/throughput vs batch size.
- `frontend/` — React dashboard (see [Dashboard](#dashboard)). `src/model.js`
  holds the pure data logic (candles, sensitivity, rates); components are one
  per panel. Tests: `test/` (vitest + Testing Library), `e2e/` (Playwright).
- `db/init.sql` — Postgres schema for the anomaly log.
- `monitoring/` — Prometheus scrape config, Grafana datasource + dashboard
  provisioning (`grafana/dashboards/finstream.json`).
- `.github/workflows/ci.yml` — CI: C++ (Release + ASan/UBSan + TSan),
  Python, frontend (vitest, build, Playwright), Docker Compose build + smoke test.
- `.env.example` — every secret and host port Compose reads; copy to `.env`.
- `scripts/e2e_local.sh` — local end-to-end smoke test (no Docker); scores
  the live run against the generator's labels with `scripts/live_eval.py`
  and checks stream seq continuity with `scripts/stream_check.py`.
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

Docker:
```bash
cp .env.example .env     # then change the passwords and the token
docker compose up --build
```
- Dashboard: http://localhost:3000
- ml_service: WebSocket :8765 (`?token=`), REST :8080 (`/api/anomalies`,
  `/healthz`, `/metrics`)
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3001, logging in with the `GRAFANA_ADMIN_*` values
  from `.env`; the "FinStream" folder holds the dashboard
- Redis :6379 and Postgres :5432, on 127.0.0.1 only

Compose refuses to start without `POSTGRES_PASSWORD` and
`GRAFANA_ADMIN_PASSWORD`. Every host port can be changed in `.env`. Every
service has a healthcheck and `restart: unless-stopped`. Startup order
follows health: Redis and Postgres, then engine and ml_service, then the
generator and dashboard. The engine reports healthy only after its startup
book rebuild. `docker compose stop` is graceful: the engine drains and acks,
ml_service commits its batch and flushes queued anomaly rows, and the
generator stops between ticks.

Verified locally with Docker Desktop on arm64 (project name `fsimprove`,
host ports remapped via an env file), not on an x86 host:

- all 8 services became healthy within about 20s;
- Prometheus scraped both targets, and the provisioned Grafana dashboard
  and datasource loaded;
- `/api/anomalies` returned 401 without the token and rows with it, and the
  WebSocket refused clients without a token;
- `docker compose restart engine` and `restart ml_service` stopped cleanly
  and resumed at the right `seq`;
- restarting the generator twice caused no duplicate order ids;
- the dashboard container, driven by headless Chromium (Playwright), showed
  live trades, a depth ladder and history rows from the token-protected
  REST API, with no page errors.

The CI workflow itself hasn't run on GitHub.

Without Docker (macOS/Linux):
```bash
redis-server --daemonize yes --port 6379
# create a `finstream` db, run db/init.sql against it

cmake -S engine -B engine/build -DCMAKE_BUILD_TYPE=Release   # needs CMake >= 3.20 + network (fetches nlohmann/json)
cmake --build engine/build -j
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 ./engine/build/engine     # optional: ENGINE_MIN_PRICE / ENGINE_MAX_PRICE

cd ml_service
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 WS_PORT=8765 HTTP_PORT=8080 \
  DATABASE_URL=postgresql://user:pass@localhost:5432/finstream \
  ../.venv/bin/python service.py      # WS_AUTH_TOKEN unset = open (logs a warning)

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
`LABELS_FILE` (write ground truth for injected orders as JSON lines),
`ORDERS_MAXLEN` (0 = never trim `orders`; see below).

Engine env: `REDIS_HOST`, `REDIS_PORT`, `ENGINE_MIN_PRICE` / `ENGINE_MAX_PRICE`
(0.01 / 2000.00), `EVENTS_MAXLEN` (100000, approximate cap on `trades` and
`order_events`; 0 = unbounded), `ENGINE_GROUP` / `ENGINE_CONSUMER`
(`engine` / `engine-1`), `METRICS_PORT` (9100; 0 = off).

ml_service env: `REDIS_HOST`, `REDIS_PORT`, `DATABASE_URL`, `WS_PORT` (8765),
`HTTP_PORT` (8080), `WS_AUTH_TOKEN` (empty = no auth), `ALLOWED_ORIGINS`
(`http://localhost:3000,http://localhost:5173`), `INFER_MAX_BATCH` (256),
`ML_GROUP` / `ML_CONSUMER` (`ml_service` / `ml-1`), `DEPTH_INTERVAL_S` (0.25),
`DEPTH_LEVELS` (10), `ARTIFACT_DIR`, and the `EMA_*` threshold settings below.

Dashboard build args (Vite, compiled into the bundle): `VITE_WS_URL`,
`VITE_API_URL`, `VITE_WS_TOKEN` (Compose passes `PUBLIC_WS_URL`,
`PUBLIC_API_URL` and `WS_AUTH_TOKEN`).

### Dashboard

- **Price chart**: 1 s candles with volume and an `HH:MM:SS` time axis. Up
  candles are hollow and down candles filled, so direction doesn't rely on
  red/green alone. Flagged trades are violet dots with a dark ring. Hover a
  candle, or Tab to the chart and use ←/→/Home/End (Esc clears), for a
  tooltip with the time range, OHLC, volume, trade count and flagged count.
  The tooltip is also a polite live region.
- **Reconstruction error strip**: MSE against the effective threshold,
  with an HTML legend.
- **Depth ladder**: top 10 bid/ask levels with size bars and the spread.
- **Trade tape**: the newest 40 trades. Flagged rows carry a ⚑ and the text
  "anomaly" for screen readers.
- **Anomaly rate per symbol**: trades and flagged share over the last 60 s
  (by trade timestamp). Each symbol name is a button that selects it.
- **Anomaly feed** across symbols, newest first, with mse / threshold.
- **History**: stored anomalies from `GET /api/anomalies`, for the active
  symbol or all symbols, with "load more" paging by cursor. It shows
  errors for 401 (bad token) and 503 (no database).
- **Sensitivity** slider (0.5×–2×): a trade counts as flagged when
  `mse > threshold / sensitivity`. At 1× that matches the server's
  decision. It re-flags the trades already on screen (the last 1,500 per
  symbol). It is a view setting: the server, Postgres and other clients are
  unaffected.
- **Pause / resume** (button or `P` outside form fields): freezes the view
  while trades queue, up to 50,000, after which the oldest are dropped and
  a notice says how many. The button shows the queue length. Resume
  applies everything queued at once.
- New anomalies are announced to screen readers at most every 5 s
  ("N new anomalies; latest …").

### REST: historical anomalies

```
GET /api/anomalies?symbol=AAPL,MSFT&since=2026-12-16T00:00:00Z&until=1797440000000&min_mse=1.5&trader=7&limit=50
Authorization: Bearer <WS_AUTH_TOKEN>        (or ?token=...)
→ {"items": [{"id", "symbol", "price", "quantity", "mse", "threshold", "detected_at",
              "timestamp", "resting_order_id", "incoming_order_id", "resting_trader",
              "incoming_trader", "seq"}, ...],
   "next_cursor": "..." | null}
```
Results are newest first. Pass `cursor=<next_cursor>` for the next page;
this is keyset pagination on `(detected_at, id)`, so it stays stable while
new rows arrive. `since` and `until` take ISO-8601 or epoch milliseconds,
`limit` is 1–500 (default 100), and a bad parameter returns 400 with a
message.

### Monitoring

The engine serves `:9100/metrics` and `/healthz`. ml_service serves
`:8080/metrics` and `/healthz`.

- Engine metrics: `engine_orders_total`, `engine_fills_total`,
  `engine_rejects_total`, `engine_malformed_total`,
  `engine_events_published_total`, `engine_inputs_acked_total`,
  `engine_input_queue_depth`, `engine_output_queue_depth`,
  `engine_last_seq`, `engine_ready`, `engine_recovery_*`.
- ml_service metrics: `ml_inference_seconds` and `ml_inference_batch_size`
  (histograms), `ml_pipeline_latency_seconds` (engine trade timestamp to
  broadcast), `ml_trades_scored_total`, `ml_anomalies_total{symbol}`,
  `ml_ws_clients`, `ml_ws_rejected_total`,
  `ml_stream_entries_skipped_total`, and `ml_db_*` (connected, queue depth,
  write errors, dropped rows).

The Grafana dashboard plots orders/s and fills/s, queue depth, inference
p50/p99, trade-to-dashboard latency, anomalies per minute by symbol, and
the Postgres writer's state.

### Security

- Secrets (Postgres password, WebSocket/API token, Grafana admin password)
  live in `.env`, which is git-ignored. `.env.example` documents them.
- WebSocket: a browser `Origin` must be listed in `ALLOWED_ORIGINS`
  (otherwise 403), and when `WS_AUTH_TOKEN` is set the client must pass
  `?token=` (otherwise 401). Clients without an `Origin` header, such as
  scripts, pass the origin check but still need the token.
- REST `/api/*`: bearer token (or `?token=`), and CORS only for
  `ALLOWED_ORIGINS`. `/healthz` and `/metrics` are unauthenticated, for the
  container network.
- **Limit:** the dashboard is a static bundle, so its token is compiled into
  the JavaScript (`VITE_WS_TOKEN`) and anyone who can load the page can read
  it. It keeps out clients that never saw the page. It is not per-user
  authentication; that would need a login flow issuing short-lived tokens.
  There's also no TLS in this stack (use a reverse proxy).

## Delivery guarantees

Orders, trades and order events go through Redis Streams with consumer
groups. Delivery is **at-least-once**: nothing is lost across a crash of
the engine or ml_service, but an event can be delivered twice, so
consumers de-duplicate by `seq`.

- **Engine input.** The engine reads `orders` as group `engine`. It
  acknowledges (XACK) an order only after writing all of that order's
  events, in the same pipeline and after the XADDs, so Redis applies the
  ack after them. A crash can therefore leave orders that were processed
  and published but not acknowledged. It never leaves orders that were
  acknowledged but whose events weren't written.
- **Engine restart.** The book lives in memory, so on startup the engine
  rebuilds it. It replays the acknowledged part of `orders` without
  publishing anything, then reprocesses the pending (delivered,
  unacknowledged) entries normally, then reads new ones. Matching is
  deterministic and the clock comes from the input entry id, so reissued
  events are **identical** to the originals, same `seq` included.
  `engine/test_streams_restart.py` crashes the engine on purpose at the
  worst moment (`ENGINE_FAULT_EXIT_BEFORE_ACK`, test only), adds more
  orders while it's down, restarts it, and checks that the de-duplicated
  output equals one uninterrupted offline run, with no seq gaps.
- **ml_service.** It reads `trades` + `order_events` as group `ml_service`.
  It drains its own pending list first after a restart, merges the two
  streams back into engine order by `seq`, and acknowledges only after
  handling. An entry whose `seq` is not above the highest one already seen
  on its stream is skipped. That high-water mark is stored in Redis in the
  same MULTI/EXEC as the XACK, so it survives restarts. Anomaly inserts are
  idempotent (`UNIQUE (seq, detected_at)`, `ON CONFLICT DO NOTHING`).
- **What can still repeat.** If ml_service crashes after handling a batch
  but before acknowledging it, that batch is handled again on restart. The
  database ignores the duplicates, but dashboard clients may see those
  trades twice. Each broadcast carries `seq`, so a client can drop them.


`RESTART_ENGINE=1 scripts/e2e_local.sh` kills the engine with `kill -9`
halfway through and restarts it. One 40s run printed `recovery: replayed
3605 acknowledged entries silently, reprocessed 9 pending; seq=5169` and
`{"events": 10418, "max_seq": 10418, "gaps": 0, "duplicates": 0, ...,
"ok": true}`. Those 9 orders had been read but not yet published when the
engine died, so no duplicates were needed. A kill in the window between
publishing and acknowledging is hard to hit by timing at this order rate,
so the restart test covers that case deterministically.

`scripts/e2e_local.sh` prints the live run scored against those labels, e.g.
`{"trades": 3408, "labeled_trades": 17, "flagged": 293, "precision": 0.027,
"recall": 0.471, "event_recall": {"fat_finger": "1/1", "off_market": "1/2",
"spoofing": "1/1", "wash_trading": "1/1"}}` (one 50s run, so only a handful
of events). At the demo anomaly rate, precision is low: the EMA threshold
flags roughly 8–13% of trades while only ~0.5% are anomalous. That range
is measured: 8.5% in a 40s local e2e run, and 11.7–13.1% over 2–4 minute
windows of the Docker Compose stack once it had been up for 5 minutes.
Each injected event produces bursts of flagged trades, so short windows
vary a lot. Right after an ml_service restart (fresh thresholds and
feature history) it ran higher: 20% over the first half of one 6-minute
run.

## Tests

```bash
cmake -S engine -B engine/build -DCMAKE_BUILD_TYPE=Release && cmake --build engine/build -j
(cd engine/build && ctest --output-on-failure)   # book unit + randomized differential vs naive book,
                                                 # SPSC stress, 300k-input protocol fuzz
.venv/bin/python -m pytest -q engine/test_differential.py   # C++ engine == Python mirror, event for event
.venv/bin/python -m pytest -q engine/test_streams_restart.py  # crash between publish and ack, restart
REDIS_PORT=6390 ./engine/build/test_redis_client            # needs a live redis on that port
cd ml_service && ../.venv/bin/python -m pytest -q   # streams (needs redis-server), API/WS auth,
                                                    # Postgres writer + pagination (needs initdb/pg_ctl)
.venv/bin/python -m pytest -q data_gen              # restart-safe order ids (needs redis-server)
cd frontend && npm install && npx vitest run      # model, components, App (mock WebSocket + fetch)
cd frontend && npx playwright install chromium && npm run test:e2e
                                                  # production build in headless Chromium,
                                                  # WebSocket + REST mocked by Playwright
DASHBOARD=1 scripts/e2e_local.sh                  # the same dashboard against the real stack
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
- Networked engine through Redis Streams (preloaded backlog, Redis on the
  same machine): ~380k orders/s (~540k events/s) including XADD of events
  and XACK; startup rebuild of a 530k-order stream ~0.6 s.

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
  (F1 ~0.48 vs ~0.66 in evaluation), and live it flags roughly 8–13% of trades. A
  static cutoff cannot adapt to a regime change, though, so the service
  keeps the EMA.
- On pool exhaustion (65,536 resting orders per symbol) new resting orders
  are rejected with `pool_exhausted`. The engine no longer crashes, but those
  orders are dropped.
- The engine has no snapshots. On restart it rebuilds the book by replaying
  the whole `orders` stream, which takes time proportional to its length
  (about 0.6 s per 530k orders on the benchmark machine) and
  requires the stream to be kept in full. With `ORDERS_MAXLEN` set, or if
  Redis loses data, the rebuilt book and the `seq` numbering won't match
  the previous run (the engine logs a warning when it detects trimming).
- One engine instance per `orders` stream. The consumer group tracks
  delivery and acks, not a way to shard matching across engines.
- Redis persistence in Compose is AOF with `everysec` fsync, so a Redis
  crash (not an engine crash) can lose up to about one second of writes.
- `EVENTS_MAXLEN` trims `trades`/`order_events`. A consumer that falls
  more than that far behind loses events, which shows up as a `seq` gap.
- The price grid is fixed per process (`ENGINE_MIN_PRICE`..`ENGINE_MAX_PRICE`,
  one 24-byte level per cent per side). At the defaults that is about
  9.6 MB of levels plus a 4 MB order pool per symbol, allocated when the
  symbol is first seen. Orders outside the range are rejected, not queued.
- Malformed messages are dropped (counted in the log), not answered with a
  reject: without a parsed id there is nothing to address the reject to.
- ml_service feature extraction is pure Python, at about 88 µs per trade
  (order events included), which caps one ml_service at about 11k trades/s.
  Micro-batching made the model itself negligible (docs/benchmarks.md §5).
- If Postgres is down for longer than about 10,000 anomalies, the oldest
  queued rows are dropped (counted in `ml_db_dropped_total`). Rows still
  queued when ml_service is killed (rather than stopped) are lost from the
  database, though they were already broadcast live.
- Restarting ml_service resets the per-symbol EMA thresholds and feature
  history, so the flag rate runs high for a while after a restart.
- The depth view is rebuilt from events, not from an engine snapshot. On
  startup ml_service replays the retained `trades`/`order_events` up to its
  committed `seq`. If `EVENTS_MAXLEN` has trimmed them, orders resting from
  before the oldest retained event are missing from the ladder (logged as a
  warning).
  An aggressive order's ack and its trades are on different streams, so
  one read can return the ack alone. The book then looks crossed, and that
  symbol's depth update is held back until the trades arrive (one
  `DEPTH_INTERVAL_S` or so). The e2e run checks that no crossed snapshot
  reaches the WebSocket.
- Dashboard: sensitivity, the flagged counter, the rates table and the
  feed only cover trades the browser received, up to 1,500 per symbol. A
  reload starts empty apart from the history panel. Candles are 1 s,
  client-side, and a trade arriving after its bucket closed is dropped from
  the chart (it still appears in the tape).
- Playwright runs Chromium only. Firefox and WebKit, and screen readers,
  were not tested; the accessibility work was checked through roles and
  labels in tests, not with assistive technology.
