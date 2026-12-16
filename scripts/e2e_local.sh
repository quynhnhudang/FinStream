#!/usr/bin/env bash
# Local end-to-end smoke test, no Docker:
#   redis + throwaway postgres + engine + ml_service + generator
# on non-default ports inside a temp dir, so it never touches a Redis or
# Postgres you already run. Runs for $DURATION seconds, checks that trades
# reached the WebSocket and anomalies reached Postgres, then stops only the
# processes it started.
#
#   scripts/e2e_local.sh            # defaults below
#   DURATION=60 scripts/e2e_local.sh
#   RESTART_ENGINE=1 scripts/e2e_local.sh   # kill -9 the engine mid-run, restart it
#
# Also checks the engine's output streams: seq 1..max with no gaps once
# duplicates are dropped (scripts/stream_check.py).
#
# Needs: redis-server, initdb/pg_ctl/psql (Postgres 14+), a C++17 compiler,
# and the Python venv (.venv) with ml_service/requirements.txt installed.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="${WORK:-$(mktemp -d -t finstream-e2e)}"
DURATION="${DURATION:-45}"
REDIS_PORT="${REDIS_PORT:-6390}"
PG_PORT="${PG_PORT:-5440}"
WS_PORT="${WS_PORT:-8799}"
PY="${PY:-$ROOT/.venv/bin/python}"
CMAKE="${CMAKE:-$(command -v cmake || echo "$ROOT/.venv/bin/cmake")}"

PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  redis-cli -p "$REDIS_PORT" shutdown nosave >/dev/null 2>&1 || true
  pg_ctl -D "$WORK/pg" stop -m fast >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$WORK"
echo "[e2e] workdir $WORK"
redis-server --port "$REDIS_PORT" --save '' --appendonly no --daemonize yes \
  --dir "$WORK" --logfile "$WORK/redis.log"

initdb -D "$WORK/pg" -U finstream --auth=trust >/dev/null
pg_ctl -D "$WORK/pg" -o "-p $PG_PORT -k $WORK -c listen_addresses=127.0.0.1" \
  -l "$WORK/pg.log" start -w >/dev/null
createdb -h 127.0.0.1 -p "$PG_PORT" -U finstream finstream
psql -h 127.0.0.1 -p "$PG_PORT" -U finstream -d finstream -q -f "$ROOT/db/init.sql"

echo "[e2e] building engine"
"$CMAKE" -S "$ROOT/engine" -B "$ROOT/engine/build" -DCMAKE_BUILD_TYPE=Release >/dev/null
"$CMAKE" --build "$ROOT/engine/build" --target engine -j 4 >/dev/null
cp "$ROOT/engine/build/engine" "$WORK/engine"

export REDIS_HOST=127.0.0.1 REDIS_PORT
"$WORK/engine" >"$WORK/engine.log" 2>&1 & ENGINE_PID=$!; PIDS+=($ENGINE_PID)
(cd "$ROOT/ml_service" && WS_PORT="$WS_PORT" \
  DATABASE_URL="postgresql://finstream@127.0.0.1:$PG_PORT/finstream" \
  exec "$PY" -u service.py) >"$WORK/ml_service.log" 2>&1 & PIDS+=($!)
sleep 4   # model load + subscribe before orders start flowing
(cd "$ROOT/data_gen" && TICK_INTERVAL_S=0.05 ANOMALY_PROB=0.005 SEED=1 LABELS_FILE="$WORK/labels.jsonl" \
  exec "$PY" -u generator.py) >"$WORK/generator.log" 2>&1 & PIDS+=($!)

PROBE_SECS=$((DURATION - 5))
"$PY" "$ROOT/scripts/ws_probe.py" "ws://127.0.0.1:$WS_PORT" "$PROBE_SECS" "$WORK/trades.jsonl" >"$WORK/probe.json" &
PROBE=$!
if [ "${RESTART_ENGINE:-0}" = 1 ]; then
  sleep $((DURATION / 2))
  echo "[e2e] kill -9 engine (pid $ENGINE_PID), restarting in 2s"
  kill -9 "$ENGINE_PID"; sleep 2
  "$WORK/engine" >>"$WORK/engine.log" 2>&1 & ENGINE_PID=$!; PIDS+=($ENGINE_PID)
  sleep $((DURATION - DURATION / 2 - 2))
else
  sleep "$DURATION"
fi
wait "$PROBE" || true

ANOMS=$(psql -h 127.0.0.1 -p "$PG_PORT" -U finstream -d finstream -tAc "SELECT count(*) FROM anomalies")
echo "[e2e] websocket probe: $(cat "$WORK/probe.json")"
echo "[e2e] anomalies in postgres: $ANOMS"
echo "[e2e] engine: $(grep -c . "$WORK/engine.log") log lines, last: $(tail -1 "$WORK/engine.log")"
grep -m1 -E "loaded trained model|NO USABLE" "$WORK/ml_service.log" | sed 's/^/[e2e] ml_service: /'
grep "recovery:" "$WORK/engine.log" | sed 's/^/[e2e] /'
STREAMS_OK=1
STREAMS=$("$PY" "$ROOT/scripts/stream_check.py" "$REDIS_PORT") || STREAMS_OK=0
echo "[e2e] streams: $STREAMS"
echo "[e2e] live vs ground truth: $("$PY" "$ROOT/scripts/live_eval.py" "$WORK/labels.jsonl" "$WORK/trades.jsonl")"

TRADES=$("$PY" -c "import json,sys; print(json.load(open('$WORK/probe.json'))['trades'])")
if [ "$TRADES" -gt 0 ] && [ "$ANOMS" -gt 0 ] && [ "$STREAMS_OK" = 1 ]; then
  echo "[e2e] PASS"
else
  echo "[e2e] FAIL (logs in $WORK)"; exit 1
fi
