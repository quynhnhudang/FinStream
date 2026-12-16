import { useEffect, useRef, useState, useCallback, useMemo } from 'react'
import throttle from 'lodash/throttle'
import CandlestickChart from './CandlestickChart.jsx'
import MseStrip from './MseStrip.jsx'
import DepthLadder from './DepthLadder.jsx'
import TradeTape from './TradeTape.jsx'
import SymbolRates from './SymbolRates.jsx'
import HistoryPanel from './HistoryPanel.jsx'
import { wsUrl } from './config'
import {
  MAX_TRADES_PER_SYMBOL, addToCandles, anomalyFeed, countFlagged, formatPrice, formatTime,
  isFlagged, pushBounded, symbolRates,
} from './model'

const FLUSH_MS = 75              // UI update cadence; WS frames are buffered in between
const MAX_MSE_POINTS = 180
const MAX_FEED_ITEMS = 60
const MAX_QUEUED = 50_000        // trades held while paused; oldest dropped beyond this
const ANNOUNCE_EVERY_MS = 5_000  // screen-reader anomaly summaries, at most this often

function useElementSize(ref, fallback) {
  const [size, setSize] = useState(fallback)
  useEffect(() => {
    if (!ref.current) return
    const ro = new ResizeObserver((entries) => {
      const { width, height } = entries[0].contentRect
      setSize({ width: Math.max(200, width), height: Math.max(80, height) })
    })
    ro.observe(ref.current)
    return () => ro.disconnect()
  }, [ref])
  return size
}

// Pause/resume shortcut, ignored while typing in a form control.
function isTypingTarget(el) {
  if (!el) return false
  const tag = el.tagName
  return tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || el.isContentEditable
}

export default function App() {
  const [connected, setConnected] = useState(false)
  const [activeSymbol, setActiveSymbol] = useState(null)
  const [tradesBySymbol, setTradesBySymbol] = useState({})
  const [candlesBySymbol, setCandlesBySymbol] = useState({})
  const [depthBySymbol, setDepthBySymbol] = useState({})
  const [tradeCount, setTradeCount] = useState(0)
  const [sensitivity, setSensitivity] = useState(1)
  const [paused, setPaused] = useState(false)
  const [queued, setQueued] = useState({ trades: 0, dropped: 0 })
  const [announcement, setAnnouncement] = useState('')

  const bufferRef = useRef([])        // trades received since the last applied flush
  const droppedRef = useRef(0)
  const depthRef = useRef({})         // latest depth message per symbol, not yet applied
  const pausedRef = useRef(false)
  const sensitivityRef = useRef(1)
  const announceRef = useRef({ last: 0, pending: 0, latest: null })

  const chartWrapRef = useRef(null)
  const mseWrapRef = useRef(null)
  const chartSize = useElementSize(chartWrapRef, { width: 800, height: 340 })
  const mseSize = useElementSize(mseWrapRef, { width: 800, height: 72 })

  useEffect(() => { sensitivityRef.current = sensitivity }, [sensitivity])

  // Apply everything buffered to React state in one go.
  const apply = useCallback(() => {
    const trades = bufferRef.current
    bufferRef.current = []
    const depth = depthRef.current
    depthRef.current = {}
    if (droppedRef.current) droppedRef.current = 0
    setQueued({ trades: 0, dropped: 0 })

    if (Object.keys(depth).length) setDepthBySymbol((prev) => ({ ...prev, ...depth }))
    if (trades.length === 0) return

    const bySym = {}
    for (const t of trades) (bySym[t.symbol] ||= []).push(t)
    setTradesBySymbol((prev) => {
      const next = { ...prev }
      for (const [sym, list] of Object.entries(bySym)) {
        next[sym] = pushBounded(prev[sym] || [], list, MAX_TRADES_PER_SYMBOL)
      }
      return next
    })
    setCandlesBySymbol((prev) => {
      const next = { ...prev }
      for (const [sym, list] of Object.entries(bySym)) {
        let candles = prev[sym] || []
        for (const t of list) candles = addToCandles(candles, t)
        next[sym] = candles
      }
      return next
    })
    setTradeCount((n) => n + trades.length)

    // Throttled polite announcement of newly flagged trades.
    const a = announceRef.current
    for (const t of trades) {
      if (isFlagged(t, sensitivityRef.current)) { a.pending += 1; a.latest = t }
    }
    const now = Date.now()
    if (a.pending > 0 && now - a.last >= ANNOUNCE_EVERY_MS) {
      setAnnouncement(`${a.pending} new ${a.pending === 1 ? 'anomaly' : 'anomalies'}; latest ${a.latest.symbol} at ${formatPrice(a.latest.price)}`)
      a.pending = 0
      a.last = now
    }
  }, [])

  const flush = useMemo(
    () => throttle(() => {
      if (pausedRef.current) {
        setQueued({ trades: bufferRef.current.length, dropped: droppedRef.current })
        return
      }
      apply()
    }, FLUSH_MS),
    [apply],
  )
  useEffect(() => () => flush.cancel(), [flush])

  const onMessage = useCallback((raw) => {
    let data
    try {
      data = JSON.parse(raw)
    } catch {
      return   // malformed frame, drop it
    }
    if (data.type === 'trade') {
      bufferRef.current.push(data)
      if (bufferRef.current.length > MAX_QUEUED) {
        const extra = bufferRef.current.length - MAX_QUEUED
        bufferRef.current.splice(0, extra)
        droppedRef.current += extra
      }
    } else if (data.type === 'depth') {
      depthRef.current[data.symbol] = data
    } else {
      return
    }
    flush()
  }, [flush])

  useEffect(() => {
    let alive = true
    let ws
    let reconnectTimer = null
    const open = () => {
      ws = new WebSocket(wsUrl())
      ws.onopen = () => { if (alive) setConnected(true) }
      ws.onclose = () => {
        if (!alive) return
        setConnected(false)
        reconnectTimer = setTimeout(open, 1500)
      }
      ws.onerror = () => ws.close()
      ws.onmessage = (evt) => { if (alive) onMessage(evt.data) }
    }
    open()
    return () => {
      alive = false
      if (reconnectTimer) clearTimeout(reconnectTimer)
      if (ws) ws.close()
    }
  }, [onMessage])

  const togglePause = useCallback(() => {
    const next = !pausedRef.current
    pausedRef.current = next
    setPaused(next)
    if (next) setQueued({ trades: bufferRef.current.length, dropped: droppedRef.current })
    else apply()
  }, [apply])

  useEffect(() => {
    const onKey = (e) => {
      if (e.key !== 'p' && e.key !== 'P') return
      if (e.ctrlKey || e.metaKey || e.altKey || isTypingTarget(e.target)) return
      e.preventDefault()
      togglePause()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [togglePause])

  const symbols = useMemo(() => Object.keys(tradesBySymbol).sort(), [tradesBySymbol])
  useEffect(() => {
    if (!activeSymbol && symbols.length > 0) setActiveSymbol(symbols[0])
  }, [symbols, activeSymbol])

  const activeTrades = (activeSymbol && tradesBySymbol[activeSymbol]) || []
  const candles = (activeSymbol && candlesBySymbol[activeSymbol]) || []
  const msePoints = useMemo(() => activeTrades.slice(-MAX_MSE_POINTS), [activeTrades])
  const feed = useMemo(() => anomalyFeed(tradesBySymbol, sensitivity, MAX_FEED_ITEMS), [tradesBySymbol, sensitivity])
  const rates = useMemo(() => symbolRates(tradesBySymbol, sensitivity), [tradesBySymbol, sensitivity])
  const flaggedCount = useMemo(() => countFlagged(tradesBySymbol, sensitivity), [tradesBySymbol, sensitivity])
  const anomalyMarkers = useMemo(() => {
    const from = candles.length ? candles[0].t : Infinity
    return activeTrades
      .filter((t) => t.timestamp >= from && isFlagged(t, sensitivity))
      .map((t) => ({ timestamp: t.timestamp, price: t.price }))
  }, [activeTrades, candles, sensitivity])

  const price = activeTrades.length ? activeTrades[activeTrades.length - 1].price : null
  const priceDir = candles.length >= 2
    ? (candles[candles.length - 1].close >= candles[candles.length - 2].close ? 'up' : 'down') : ''

  return (
    <div className="terminal">
      <header className="header">
        <h1 className="wordmark">
          FINSTREAM <span className="sub">trade reconciliation terminal</span>
        </h1>
        <div className="header-right">
          {symbols.length > 0 && (
            <div className="control">
              <label className="control-label" htmlFor="symbol-select">Symbol</label>
              <select id="symbol-select" className="symbol-select" value={activeSymbol || ''} onChange={(e) => setActiveSymbol(e.target.value)}>
                {symbols.map((s) => <option key={s} value={s}>{s}</option>)}
              </select>
            </div>
          )}
          <div className="control sensitivity">
            <span className="control-label" id="sens-label">Sensitivity</span>
            <input
              type="range" min="0.5" max="2" step="0.05" value={sensitivity}
              aria-labelledby="sens-label"
              aria-valuetext={`${sensitivity.toFixed(2)} times; threshold scaled by ${(1 / sensitivity).toFixed(2)}`}
              onChange={(e) => setSensitivity(Number(e.target.value))}
            />
            <output className="control-value">{sensitivity.toFixed(2)}×</output>
          </div>
          <button
            type="button" className={`pause-button ${paused ? 'paused' : ''}`} aria-pressed={paused}
            onClick={togglePause} title="Pause or resume the live view (shortcut: P)"
          >
            {paused ? `Resume (${queued.trades} queued)` : 'Pause'}
          </button>
          <div className="conn-status">
            <span className={`conn-dot ${connected ? 'live' : 'down'}`} aria-hidden="true" />
            {connected ? 'LIVE' : 'RECONNECTING'}
          </div>
        </div>
      </header>

      {paused && queued.dropped > 0 && (
        <div className="notice" role="status">
          Paused too long: {queued.dropped} oldest queued trades were dropped (the queue keeps {MAX_QUEUED}).
        </div>
      )}
      <div className="sr-only" role="status" aria-live="polite">{announcement}</div>

      <div className="body">
        <main className="main-col">
          <section className="chart-panel" aria-label="Price chart">
            <div className="panel-label">
              <span>{activeSymbol || 'awaiting feed…'}</span>
              <span className={`price-readout ${priceDir}`}>{formatPrice(price)}</span>
            </div>
            <div className="chart-area" ref={chartWrapRef}>
              {candles.length > 0 ? (
                <CandlestickChart
                  candles={candles} anomalyMarkers={anomalyMarkers} symbol={activeSymbol}
                  width={chartSize.width} height={chartSize.height}
                />
              ) : (
                <div className="feed-empty">Waiting for trade stream from the matching engine…</div>
              )}
            </div>
          </section>

          <section className="mse-strip-wrap" aria-label="Reconstruction error">
            <div className="panel-label">
              <span>reconstruction error vs. threshold</span>
              <span className="legend" aria-hidden="true">
                <span className="lg lg-mse" />mse
                <span className="lg lg-thr" />threshold ÷ sensitivity
                <span className="lg lg-dot" />flagged
              </span>
            </div>
            <div ref={mseWrapRef}>
              {msePoints.length > 0 && (
                <MseStrip points={msePoints} width={mseSize.width} height={72} sensitivity={sensitivity} />
              )}
            </div>
          </section>

          <div className="lower-grid">
            <DepthLadder depth={activeSymbol ? depthBySymbol[activeSymbol] : null} symbol={activeSymbol} />
            <TradeTape trades={activeTrades} sensitivity={sensitivity} symbol={activeSymbol} />
          </div>
          <HistoryPanel symbol={activeSymbol} />
        </main>

        <aside className="sidebar" aria-label="Summary">
          <div className="stats-row">
            <div className="stat-cell">
              <div className="label">trades</div>
              <div className="value" data-testid="trade-count">{tradeCount}</div>
            </div>
            <div className="stat-cell" title={`Among the last ${MAX_TRADES_PER_SYMBOL} trades per symbol, at the current sensitivity`}>
              <div className="label">flagged</div>
              <div className="value anomaly" data-testid="flagged-count">{flaggedCount}</div>
            </div>
          </div>

          <SymbolRates rates={rates} active={activeSymbol} onSelect={setActiveSymbol} />

          <section className="feed-section" aria-labelledby="feed-title">
            <h2 id="feed-title" className="feed-header">anomaly feed</h2>
            <ul className="feed">
              {feed.length === 0 && <li className="feed-empty">No anomalies flagged yet</li>}
              {feed.map((a) => (
                <li className="feed-item" key={a.seq ?? `${a.symbol}-${a.timestamp}-${a.price}`}>
                  <div className="row1">
                    <button type="button" className="link-button sym" onClick={() => setActiveSymbol(a.symbol)}>{a.symbol}</button>
                    <span className="px">{formatPrice(a.price)}</span>
                  </div>
                  <div className="row2">
                    <span>qty {a.quantity}</span>
                    <span>{formatTime(a.timestamp)}</span>
                    <span>mse {a.mse.toFixed(1)}{a.threshold != null ? ` / ${(a.threshold / sensitivity).toFixed(1)}` : ''}</span>
                  </div>
                </li>
              ))}
            </ul>
          </section>
        </aside>
      </div>
    </div>
  )
}
