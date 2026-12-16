"""
Postgres access for ml_service.

AnomalyWriter: anomaly rows go into a bounded in-memory queue and a
background task writes them in batches. Connecting and writing are retried
with exponential backoff (0.5 s doubling to 30 s, with jitter), so a
Postgres outage or slow start never stalls scoring or the live feed. If the
queue fills up during a long outage, the oldest rows are dropped and
counted (ml_db_dropped_total). Inserts are idempotent on (seq, detected_at).

build_anomaly_query: the filter/pagination logic behind
GET /api/anomalies, kept as a pure function so it can be tested without a
database.
"""
import asyncio
import base64
import logging
import random
from datetime import datetime, timezone

import metrics

log = logging.getLogger(__name__)

try:
    import asyncpg
except ImportError:  # pragma: no cover
    asyncpg = None

INSERT_SQL = """
INSERT INTO anomalies (symbol, price, quantity, mse, threshold, detected_at,
                       resting_order_id, incoming_order_id, resting_trader, incoming_trader, seq)
VALUES ($1, $2, $3, $4, $5, to_timestamp($6 / 1000.0), $7, $8, $9, $10, $11)
ON CONFLICT (seq, detected_at) DO NOTHING
"""


def anomaly_row(trade, mse, threshold):
    return (trade["symbol"], float(trade["price"]), int(trade["quantity"]), float(mse), float(threshold),
            trade["timestamp"], trade.get("resting_order_id"), trade.get("incoming_order_id"),
            trade.get("resting_trader"), trade.get("incoming_trader"), trade.get("seq"))


class Backoff:
    def __init__(self, base=0.5, cap=30.0):
        self.base, self.cap, self.attempt = base, cap, 0

    def next_delay(self):
        d = min(self.cap, self.base * (2 ** self.attempt))
        self.attempt += 1
        return d * random.uniform(0.8, 1.2)

    def reset(self):
        self.attempt = 0


class AnomalyWriter:
    def __init__(self, dsn, max_queue=10000, batch=200, backoff=(0.5, 30.0)):
        self.dsn = dsn
        self.backoff = backoff   # (first delay, cap) in seconds
        self.queue = asyncio.Queue(maxsize=max_queue)
        self.batch = batch
        self.pool = None
        self._task = None
        self._inflight = 0   # rows taken off the queue but not yet written

    def start(self):
        if self.dsn and asyncpg is not None:
            self._task = asyncio.create_task(self._run())
        else:
            log.warning("DATABASE_URL not set (or asyncpg missing); anomalies will not be persisted")

    def backlog(self):
        """Rows accepted but not yet in Postgres."""
        return self.queue.qsize() + self._inflight

    def submit(self, row):
        if self._task is None:
            return
        if self.queue.full():
            self.queue.get_nowait()
            metrics.DB_DROPPED.inc()
        self.queue.put_nowait(row)
        metrics.DB_QUEUE_DEPTH.set(self.backlog())

    async def _connect(self, backoff):
        while self.pool is None:
            try:
                self.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=4)
                metrics.DB_CONNECTED.set(1)
                backoff.reset()
                log.info("connected to Postgres")
            except Exception as e:  # noqa: BLE001 - any connect failure is retried
                metrics.DB_WRITE_ERRORS.inc()
                delay = backoff.next_delay()
                log.warning(f"Postgres connect failed ({e.__class__.__name__}: {e}); retrying in {delay:.1f}s")
                await asyncio.sleep(delay)

    async def _run(self):
        backoff = Backoff(*self.backoff)
        pending = []
        while True:
            if not pending:
                row = await self.queue.get()
                pending = [row]
                while len(pending) < self.batch and not self.queue.empty():
                    pending.append(self.queue.get_nowait())
                self._inflight = len(pending)
            await self._connect(backoff)
            try:
                async with self.pool.acquire() as conn:
                    await conn.executemany(INSERT_SQL, pending)
                pending = []
                self._inflight = 0
                metrics.DB_QUEUE_DEPTH.set(self.backlog())
                backoff.reset()
            except Exception as e:  # noqa: BLE001 - keep the rows, reconnect, retry
                metrics.DB_WRITE_ERRORS.inc()
                metrics.DB_CONNECTED.set(0)
                delay = backoff.next_delay()
                log.warning(f"Postgres write failed ({e.__class__.__name__}: {e}); retrying in {delay:.1f}s")
                pool, self.pool = self.pool, None
                try:
                    pool.terminate()
                except Exception:  # noqa: BLE001
                    pass
                await asyncio.sleep(delay)

    async def close(self, timeout=5.0):
        """Give queued rows up to `timeout` seconds to be written, then stop."""
        if self._task is None:
            return
        deadline = asyncio.get_running_loop().time() + timeout
        while self.backlog() and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.05)
        if self.backlog():
            log.warning(f"shutting down with {self.backlog()} anomaly rows unwritten")
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
        if self.pool is not None:
            await self.pool.close()


# ---------------------------------------------------------------- queries

MAX_LIMIT = 500


def _parse_time(value, name):
    """ISO-8601 (naive = UTC) or epoch milliseconds -> aware datetime."""
    try:
        if value.isdigit():
            return datetime.fromtimestamp(int(value) / 1000.0, tz=timezone.utc)
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (ValueError, OverflowError, OSError):
        raise ValueError(f"{name}: expected ISO-8601 time or epoch milliseconds") from None


def encode_cursor(detected_at, row_id):
    raw = f"{detected_at.isoformat()}|{row_id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor):
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        ts, row_id = raw.split("|")
        return datetime.fromisoformat(ts), int(row_id)
    except (ValueError, UnicodeDecodeError):
        raise ValueError("cursor: invalid") from None


def build_anomaly_query(params):
    """Query-string params -> (sql, args, limit). Newest first; keyset
    pagination on (detected_at, id) via an opaque cursor. Raises ValueError
    with a client-facing message for bad input."""
    where, args = [], []

    def arg(v):
        args.append(v)
        return f"${len(args)}"

    symbols = [s.strip().upper() for s in params.get("symbol", "").split(",") if s.strip()]
    if symbols:
        if any(not s.replace(".", "").replace("_", "").replace("-", "").isalnum() or len(s) > 15
               for s in symbols):
            raise ValueError("symbol: invalid")
        where.append(f"symbol = ANY({arg(symbols)}::text[])")
    if params.get("since"):
        where.append(f"detected_at >= {arg(_parse_time(params['since'], 'since'))}")
    if params.get("until"):
        where.append(f"detected_at < {arg(_parse_time(params['until'], 'until'))}")
    if params.get("min_mse"):
        try:
            where.append(f"mse >= {arg(float(params['min_mse']))}")
        except ValueError:
            raise ValueError("min_mse: expected a number") from None
    if params.get("trader"):
        try:
            t = int(params["trader"])
        except ValueError:
            raise ValueError("trader: expected an integer") from None
        p = arg(t)
        where.append(f"(resting_trader = {p} OR incoming_trader = {p})")
    if params.get("cursor"):
        ts, row_id = decode_cursor(params["cursor"])
        where.append(f"(detected_at, id) < ({arg(ts)}, {arg(row_id)})")
    try:
        limit = int(params.get("limit", 100))
    except ValueError:
        raise ValueError("limit: expected an integer") from None
    if not 1 <= limit <= MAX_LIMIT:
        raise ValueError(f"limit: must be 1..{MAX_LIMIT}")

    sql = ("SELECT id, symbol, price, quantity, mse, threshold, detected_at, resting_order_id, "
           "incoming_order_id, resting_trader, incoming_trader, seq FROM anomalies")
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += f" ORDER BY detected_at DESC, id DESC LIMIT {arg(limit + 1)}"   # +1: is there a next page?
    return sql, args, limit


async def query_anomalies(pool, params):
    sql, args, limit = build_anomaly_query(params)
    async with pool.acquire() as conn:
        rows = await conn.fetch(sql, *args)
    page = rows[:limit]
    items = [{
        "id": r["id"], "symbol": r["symbol"], "price": float(r["price"]), "quantity": r["quantity"],
        "mse": r["mse"], "threshold": r["threshold"],
        "detected_at": r["detected_at"].isoformat(),
        "timestamp": int(r["detected_at"].timestamp() * 1000),
        "resting_order_id": r["resting_order_id"], "incoming_order_id": r["incoming_order_id"],
        "resting_trader": r["resting_trader"], "incoming_trader": r["incoming_trader"], "seq": r["seq"],
    } for r in page]
    next_cursor = encode_cursor(page[-1]["detected_at"], page[-1]["id"]) if len(rows) > limit else None
    return {"items": items, "next_cursor": next_cursor}
