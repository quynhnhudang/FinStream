# FinStream — High-Frequency Trade Reconciliation

Trading sim + anomaly detection: C++ matching engine, PyTorch autoencoder,
Merton jump-diffusion data generator, React/Canvas dashboard, Docker Compose
for the plumbing (Redis + Postgres).

```
 data_gen (Python)          engine (C++)              ml_service (Python)          frontend (React)
 jump-diffusion price   →   SPSC queue + pool     →    feature extraction    →     candlesticks
 path -> order flow          + price-time              + autoencoder MSE           + MSE/threshold strip
    │                        priority matching         + EMA threshold             + anomaly feed
    │                             │                          │                          ▲
    └──────────► Redis "orders" ──┘                          │                          │
                       Redis "trades" ◄──────────────────────┘                          │
                                                             └── WebSocket :8765 ────────┘
                                                             └── Postgres (anomaly log)
```

## Layout

- `engine/` — C++ matching engine. SPSC queue, memory pool, price-time
  priority order book, a small hand-rolled Redis client (raw RESP over TCP,
  no hiredis needed for just publish/subscribe).
- `ml_service/` — autoencoder (16-8-4-2-4-8-16, LeakyReLU) + EMA dynamic
  threshold + feature extraction + WebSocket server + Postgres logging.
- `data_gen/` — Merton jump-diffusion price simulator, publishes order flow
  to Redis, can inject fat-finger orders for testing the detector.
- `frontend/` — React dashboard, canvas-rendered candles + volume + an
  MSE/threshold strip, WebSocket client with throttled updates.
- `db/init.sql` — Postgres schema for the anomaly log.
- `docker-compose.yml` + per-service Dockerfiles.

## Running it

Docker (once you've got a daemon running locally):
```bash
docker compose up --build
```
Dashboard at http://localhost:3000, ML service WebSocket at :8765, Postgres
at :5432, Redis at :6379.

Without Docker:
```bash
redis-server --daemonize yes --port 6379

# create a `finstream` db, run db/init.sql against it

cd engine && g++ -std=c++17 -O2 -pthread main.cpp -o engine
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 ./engine

cd ml_service && pip install -r requirements.txt
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 WS_PORT=8765 \
  DATABASE_URL=postgresql://user:pass@localhost:5432/finstream \
  python3 service.py

cd data_gen && pip install redis numpy
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 SYMBOLS=AAPL,MSFT,TSLA python3 generator.py

cd frontend && npm install && npm run dev
```

Tests:
```bash
cd engine && g++ -std=c++17 -O2 -pthread test_orderbook.cpp -o test_orderbook && ./test_orderbook
cd ml_service && python3 test_autoencoder.py
cd frontend && npm install && npx vitest run
```

## Notes

- The autoencoder ships randomly initialized. It still gives a usable
  relative-anomaly signal since the EMA baseline adapts to whatever "normal"
  looks like in your data, but for anything real you'd want to train it on
  historical trades first and load the weights in `service.py`.
- The EMA threshold only updates its baseline on points classified as
  normal — otherwise a run of anomalies drags the mean up until the
  detector stops flagging them.
- Engine has no persistence — order book starts flat on restart. A real
  system would snapshot/replay from a sequence log.
- Docker Compose file is written and reviewed carefully but not run through
  an actual Docker daemon in this environment. Everything it packages was
  tested by running the components directly.
