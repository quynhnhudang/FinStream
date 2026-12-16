// Pure data logic for the dashboard (no React), unit-tested in test/model.test.js.

export const BUCKET_MS = 1000
export const MAX_CANDLES = 90
export const MAX_TRADES_PER_SYMBOL = 1500
export const RATE_WINDOW_MS = 60_000

// Sensitivity s scales the server's adaptive threshold by 1/s: s > 1 flags
// more trades, s < 1 fewer. At s = 1 this is exactly the server's decision.
// While the server has no threshold yet (warm-up) its own flag is used.
export function isFlagged(trade, sensitivity = 1) {
  if (trade.threshold == null || !Number.isFinite(trade.threshold)) return !!trade.is_anomaly
  return trade.mse > trade.threshold / sensitivity
}

// Append a trade to a symbol's candle list (1 s buckets). Returns a new list.
export function addToCandles(list, trade, bucketMs = BUCKET_MS, max = MAX_CANDLES) {
  const t = Math.floor(trade.timestamp / bucketMs) * bucketMs
  const last = list[list.length - 1]
  if (last && last.t === t) {
    const updated = {
      ...last,
      high: Math.max(last.high, trade.price),
      low: Math.min(last.low, trade.price),
      close: trade.price,
      volume: last.volume + trade.quantity,
      trades: last.trades + 1,
    }
    return [...list.slice(0, -1), updated]
  }
  if (last && t < last.t) return list   // late trade for an old bucket: ignore
  const fresh = {
    t, bucketMs, open: trade.price, high: trade.price, low: trade.price, close: trade.price,
    volume: trade.quantity, trades: 1,
  }
  const next = [...list, fresh]
  return next.length > max ? next.slice(next.length - max) : next
}

export function pushBounded(list, items, max) {
  const next = list.concat(items)
  return next.length > max ? next.slice(next.length - max) : next
}

// Per-symbol activity over the last windowMs (by trade timestamp, relative
// to the newest trade seen, so a paused or replayed feed still makes sense).
export function symbolRates(tradesBySymbol, sensitivity = 1, windowMs = RATE_WINDOW_MS) {
  let newest = 0
  for (const list of Object.values(tradesBySymbol)) {
    if (list.length) newest = Math.max(newest, list[list.length - 1].timestamp)
  }
  const since = newest - windowMs
  return Object.keys(tradesBySymbol).sort().map((symbol) => {
    let trades = 0
    let flagged = 0
    for (const t of tradesBySymbol[symbol]) {
      if (t.timestamp <= since) continue
      trades += 1
      if (isFlagged(t, sensitivity)) flagged += 1
    }
    return { symbol, trades, flagged, rate: trades ? flagged / trades : 0, perMin: (trades * 60_000) / windowMs }
  })
}

// Newest-first flagged trades across symbols.
export function anomalyFeed(tradesBySymbol, sensitivity = 1, limit = 60) {
  const out = []
  for (const list of Object.values(tradesBySymbol)) {
    for (let i = list.length - 1; i >= 0 && out.length < limit * 4; i--) {
      if (isFlagged(list[i], sensitivity)) out.push(list[i])
    }
  }
  out.sort((a, b) => (b.seq ?? b.timestamp) - (a.seq ?? a.timestamp))
  return out.slice(0, limit)
}

export function countFlagged(tradesBySymbol, sensitivity = 1) {
  let n = 0
  for (const list of Object.values(tradesBySymbol)) for (const t of list) if (isFlagged(t, sensitivity)) n += 1
  return n
}

const pad = (n, w = 2) => String(n).padStart(w, '0')

export function formatTime(ms, withMillis = false) {
  const d = new Date(ms)
  const base = `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
  return withMillis ? `${base}.${pad(d.getMilliseconds(), 3)}` : base
}

export function formatPrice(p) {
  return p == null ? '—' : Number(p).toFixed(2)
}
