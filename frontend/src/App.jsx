import { useEffect, useRef, useState, useCallback, useMemo } from 'react'
import throttle from 'lodash/throttle'
import CandlestickChart from './CandlestickChart.jsx'
import MseStrip from './MseStrip.jsx'

const WS_URL = import.meta.env.VITE_WS_URL || 'ws://localhost:8765'
const BUCKET_MS = 1000
const MAX_CANDLES = 90
const MAX_MSE_POINTS = 180
const MAX_FEED_ITEMS = 60

function useDashboardSize(ref) {
  const [size, setSize] = useState({ width: 800, height: 380 })
  useEffect(() => {
    if (!ref.current) return
    const el = ref.current
    const ro = new ResizeObserver((entries) => {
      const { width, height } = entries[0].contentRect
      setSize({ width: Math.max(200, width), height: Math.max(120, height) })
    })
    ro.observe(el)
    return () => ro.disconnect()
  }, [ref])
  return size
}

export default function App() {
  const [connected, setConnected] = useState(false)
  const [symbols, setSymbols] = useState([])
  const [activeSymbol, setActiveSymbol] = useState(null)

  const [candlesBySymbol, setCandlesBySymbol] = useState({})
  const [msePointsBySymbol, setMsePointsBySymbol] = useState({})
  const [anomalyFeed, setAnomalyFeed] = useState([])
  const [lastPrice, setLastPrice] = useState({})
  const [stats, setStats] = useState({ tradeCount: 0, anomalyCount: 0 })

  const bufferRef = useRef([])
  const candleWorkingRef = useRef({})

  const chartWrapRef = useRef(null)
  const mseWrapRef = useRef(null)
  const chartSize = useDashboardSize(chartWrapRef)
  const mseSize = useDashboardSize(mseWrapRef)

  const flush = useMemo(
    () =>
      throttle(() => {
        const buffered = bufferRef.current
        bufferRef.current = []
        if (buffered.length === 0) return

        setCandlesBySymbol((prev) => {
          const next = { ...prev }
          for (const tick of buffered) {
            const sym = tick.symbol
            const bucketT = Math.floor(tick.timestamp / BUCKET_MS) * BUCKET_MS
            const list = next[sym] ? [...next[sym]] : []
            const working = candleWorkingRef.current[sym]

            if (working && working.t === bucketT) {
              working.high = Math.max(working.high, tick.price)
              working.low = Math.min(working.low, tick.price)
              working.close = tick.price
              working.volume += tick.quantity
              list[list.length - 1] = { ...working }
            } else {
              const fresh = {
                t: bucketT,
                bucketMs: BUCKET_MS,
                open: tick.price,
                high: tick.price,
                low: tick.price,
                close: tick.price,
                volume: tick.quantity,
              }
              candleWorkingRef.current[sym] = fresh
              list.push(fresh)
              if (list.length > MAX_CANDLES) list.shift()
            }
            next[sym] = list
          }
          return next
        })

        setMsePointsBySymbol((prev) => {
          const next = { ...prev }
          for (const tick of buffered) {
            const sym = tick.symbol
            const list = next[sym] ? [...next[sym]] : []
            list.push({ mse: tick.mse, threshold: tick.threshold, is_anomaly: tick.is_anomaly })
            if (list.length > MAX_MSE_POINTS) list.shift()
            next[sym] = list
          }
          return next
        })

        setLastPrice((prev) => {
          const next = { ...prev }
          for (const tick of buffered) next[tick.symbol] = tick.price
          return next
        })

        const newAnomalies = buffered.filter((t) => t.is_anomaly)
        if (newAnomalies.length > 0) {
          setAnomalyFeed((prev) => [...newAnomalies].reverse().concat(prev).slice(0, MAX_FEED_ITEMS))
        }

        setStats((prev) => ({
          tradeCount: prev.tradeCount + buffered.length,
          anomalyCount: prev.anomalyCount + newAnomalies.length,
        }))

        setSymbols((prev) => {
          const seen = new Set(prev)
          let changed = false
          for (const t of buffered) {
            if (!seen.has(t.symbol)) {
              seen.add(t.symbol)
              changed = true
            }
          }
          return changed ? Array.from(seen).sort() : prev
        })
      }, 75),
    [],
  )

  const connect = useCallback(() => {
    const mountedRef = { current: true }
    let ws
    let reconnectTimer = null

    const open = () => {
      ws = new WebSocket(WS_URL)
      ws.onopen = () => {
        if (mountedRef.current) setConnected(true)
      }
      ws.onclose = () => {
        if (!mountedRef.current) return
        setConnected(false)
        reconnectTimer = setTimeout(open, 1500)
      }
      ws.onerror = () => ws.close()
      ws.onmessage = (evt) => {
        if (!mountedRef.current) return
        try {
          const data = JSON.parse(evt.data)
          if (data.type !== 'trade') return
          bufferRef.current.push(data)
          flush()
        } catch {
          // malformed frame, drop it
        }
      }
    }
    open()

    return () => {
      mountedRef.current = false
      if (reconnectTimer) clearTimeout(reconnectTimer)
      if (ws) ws.close()
    }
  }, [flush])

  useEffect(() => {
    const cleanup = connect()
    return cleanup
  }, [connect])

  useEffect(() => {
    if (!activeSymbol && symbols.length > 0) setActiveSymbol(symbols[0])
  }, [symbols, activeSymbol])

  const candles = (activeSymbol && candlesBySymbol[activeSymbol]) || []
  const msePoints = (activeSymbol && msePointsBySymbol[activeSymbol]) || []
  const price = activeSymbol ? lastPrice[activeSymbol] : null
  const priceDir =
    candles.length >= 2 ? (candles[candles.length - 1].close >= candles[candles.length - 2].close ? 'up' : 'down') : ''

  const anomalyMarkers = anomalyFeed
    .filter((a) => a.symbol === activeSymbol)
    .map((a) => ({ timestamp: a.timestamp, price: a.price }))

  return (
    <div className="terminal">
      <header className="header">
        <div className="wordmark">
          FINSTREAM <span className="sub">trade reconciliation terminal</span>
        </div>
        <div className="header-right">
          {symbols.length > 0 && (
            <select
              className="symbol-select"
              value={activeSymbol || ''}
              onChange={(e) => setActiveSymbol(e.target.value)}
            >
              {symbols.map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          )}
          <div className="conn-status">
            <span className={`conn-dot ${connected ? 'live' : 'down'}`} />
            {connected ? 'LIVE' : 'RECONNECTING'}
          </div>
        </div>
      </header>

      <div className="body">
        <div className="main-col">
          <div className="chart-panel" ref={chartWrapRef}>
            <div className="panel-label">
              <span>{activeSymbol || 'awaiting feed…'}</span>
              <span className={`price-readout ${priceDir}`}>
                {price != null ? price.toFixed(2) : '—'}
              </span>
            </div>
            {candles.length > 0 ? (
              <CandlestickChart
                candles={candles}
                anomalyMarkers={anomalyMarkers}
                width={chartSize.width}
                height={chartSize.height}
              />
            ) : (
              <div className="feed-empty">Waiting for trade stream from the matching engine…</div>
            )}
          </div>
          <div className="mse-strip-wrap" ref={mseWrapRef}>
            <div className="panel-label">
              <span>reconstruction error vs. adaptive threshold</span>
            </div>
            {msePoints.length > 0 && (
              <MseStrip points={msePoints} width={mseSize.width} height={72} />
            )}
          </div>
        </div>

        <aside className="sidebar">
          <div className="stats-row">
            <div className="stat-cell">
              <div className="label">trades</div>
              <div className="value">{stats.tradeCount}</div>
            </div>
            <div className="stat-cell">
              <div className="label">anomalies</div>
              <div className="value anomaly">{stats.anomalyCount}</div>
            </div>
          </div>
          <div className="feed-header">anomaly feed</div>
          <div className="feed">
            {anomalyFeed.length === 0 && <div className="feed-empty">No anomalies flagged yet</div>}
            {anomalyFeed.map((a, i) => (
              <div className="feed-item" key={`${a.symbol}-${a.timestamp}-${i}`}>
                <div className="row1">
                  <span className="sym">{a.symbol}</span>
                  <span className="px">{a.price.toFixed(2)}</span>
                </div>
                <div className="row2">
                  <span>qty {a.quantity}</span>
                  <span>mse {a.mse.toFixed(1)}</span>
                </div>
              </div>
            ))}
          </div>
        </aside>
      </div>
    </div>
  )
}
