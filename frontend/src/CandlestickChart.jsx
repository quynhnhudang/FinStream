import { useRef, useEffect, useMemo, useState } from 'react'
import * as d3 from 'd3'
import { formatPrice, formatTime } from './model'

const MARGIN = { top: 8, right: 56, bottom: 20, left: 0 }
const VOLUME_HEIGHT = 44
const COLORS = { up: '#3ddc97', down: '#ff6b6b', anomaly: '#a78bfa', surface: '#12161d', grid: '#1e242c', axis: '#6b7280' }

function layout(candles, width, height) {
  const priceHeight = height - VOLUME_HEIGHT - MARGIN.top - MARGIN.bottom
  const x = d3.scaleBand().domain(candles.map((d) => d.t)).range([MARGIN.left, width - MARGIN.right]).padding(0.35)
  const yMin = d3.min(candles, (d) => d.low)
  const yMax = d3.max(candles, (d) => d.high)
  const pad = (yMax - yMin) * 0.08 || 1
  const y = d3.scaleLinear().domain([yMin - pad, yMax + pad]).range([MARGIN.top + priceHeight, MARGIN.top])
  const volBottom = height - MARGIN.bottom
  const yVol = d3.scaleLinear().domain([0, d3.max(candles, (d) => d.volume) || 1])
    .range([volBottom, MARGIN.top + priceHeight + 8])
  return { x, y, yVol, volBottom }
}

// Candles + volume on a canvas (one paint per frame instead of thousands of
// SVG nodes). Up candles are hollow and down candles filled, so direction
// never relies on red/green alone. Anomalies are violet ringed dots.
//
// Inspect a candle by hovering, or focus the chart (Tab) and use
// Left/Right/Home/End; Escape clears. The tooltip doubles as a polite live
// region for screen readers.
export default function CandlestickChart({ candles, anomalyMarkers, width, height, symbol }) {
  const canvasRef = useRef(null)
  const [selectedT, setSelectedT] = useState(null)

  const flaggedByBucket = useMemo(() => {
    const m = new Map()
    for (const a of anomalyMarkers) {
      const t = Math.floor(a.timestamp / (candles[0]?.bucketMs || 1000)) * (candles[0]?.bucketMs || 1000)
      m.set(t, (m.get(t) || 0) + 1)
    }
    return m
  }, [anomalyMarkers, candles])

  const selectedIndex = selectedT == null ? -1 : candles.findIndex((c) => c.t === selectedT)
  const selected = selectedIndex >= 0 ? candles[selectedIndex] : null

  useEffect(() => {
    const canvas = canvasRef.current
    if (!canvas || candles.length === 0) return
    const dpr = window.devicePixelRatio || 1
    canvas.width = width * dpr
    canvas.height = height * dpr
    canvas.style.width = `${width}px`
    canvas.style.height = `${height}px`
    const ctx = canvas.getContext('2d')
    if (!ctx) return
    ctx.scale(dpr, dpr)
    ctx.clearRect(0, 0, width, height)
    const { x, y, yVol, volBottom } = layout(candles, width, height)
    const bw = x.bandwidth()

    // recessive grid + price axis
    ctx.font = '10px "IBM Plex Mono", monospace'
    ctx.lineWidth = 1
    for (const tick of y.ticks(4)) {
      const yy = Math.round(y(tick)) + 0.5
      ctx.strokeStyle = COLORS.grid
      ctx.beginPath()
      ctx.moveTo(MARGIN.left, yy)
      ctx.lineTo(width - MARGIN.right, yy)
      ctx.stroke()
      ctx.fillStyle = COLORS.axis
      ctx.textAlign = 'left'
      ctx.fillText(tick.toFixed(2), width - MARGIN.right + 6, yy + 3)
    }

    // time axis: ~6 labels
    const every = Math.max(1, Math.ceil(candles.length / 6))
    ctx.textAlign = 'center'
    ctx.fillStyle = COLORS.axis
    candles.forEach((d, i) => {
      if ((candles.length - 1 - i) % every !== 0) return
      ctx.fillText(formatTime(d.t), x(d.t) + bw / 2, height - 5)
    })

    for (const d of candles) {
      const cx = x(d.t) + bw / 2
      const up = d.close >= d.open
      const color = up ? COLORS.up : COLORS.down
      ctx.strokeStyle = color
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(cx, y(d.high))
      ctx.lineTo(cx, y(d.low))
      ctx.stroke()
      const top = y(Math.max(d.open, d.close))
      const h = Math.max(1, y(Math.min(d.open, d.close)) - top)
      if (up) {
        ctx.fillStyle = COLORS.surface
        ctx.fillRect(x(d.t), top, bw, h)
        ctx.strokeRect(x(d.t) + 0.5, top + 0.5, Math.max(1, bw - 1), Math.max(1, h - 1))
      } else {
        ctx.fillStyle = color
        ctx.fillRect(x(d.t), top, bw, h)
      }
      ctx.fillStyle = up ? 'rgba(61,220,151,0.40)' : 'rgba(255,107,107,0.40)'
      const volTop = yVol(d.volume)
      ctx.fillRect(x(d.t), volTop, bw, volBottom - volTop)
    }

    if (selected) {
      ctx.strokeStyle = '#e8eaed'
      ctx.setLineDash([2, 2])
      ctx.strokeRect(x(selected.t) - 3.5, MARGIN.top + 0.5, bw + 7, volBottom - MARGIN.top)
      ctx.setLineDash([])
    }

    for (const m of anomalyMarkers) {
      const bucket = candles.find((c) => m.timestamp >= c.t && m.timestamp < c.t + c.bucketMs)
      if (!bucket) continue
      const cx = x(bucket.t) + bw / 2
      const cy = y(m.price)
      ctx.beginPath()
      ctx.arc(cx, cy, 5.5, 0, Math.PI * 2)   // surface ring keeps the dot legible on any candle
      ctx.fillStyle = COLORS.surface
      ctx.fill()
      ctx.beginPath()
      ctx.arc(cx, cy, 4, 0, Math.PI * 2)
      ctx.fillStyle = COLORS.anomaly
      ctx.fill()
    }
  }, [candles, anomalyMarkers, width, height, selected])

  function pick(clientX) {
    const canvas = canvasRef.current
    if (!canvas || candles.length === 0) return
    const rect = canvas.getBoundingClientRect()
    const { x } = layout(candles, width, height)
    const px = clientX - rect.left
    const half = x.bandwidth() / 2
    let best = null
    for (const c of candles) {   // nearest candle centre (<= 90 candles)
      if (!best || Math.abs(x(c.t) + half - px) < Math.abs(x(best.t) + half - px)) best = c
    }
    setSelectedT(best ? best.t : null)
  }

  function onKeyDown(e) {
    if (candles.length === 0) return
    let i = selectedIndex
    if (e.key === 'ArrowLeft') i = i < 0 ? candles.length - 1 : Math.max(0, i - 1)
    else if (e.key === 'ArrowRight') i = i < 0 ? candles.length - 1 : Math.min(candles.length - 1, i + 1)
    else if (e.key === 'Home') i = 0
    else if (e.key === 'End') i = candles.length - 1
    else if (e.key === 'Escape') { setSelectedT(null); return }
    else return
    e.preventDefault()
    setSelectedT(candles[i].t)
  }

  let tipLeft = 0
  if (selected) {
    const { x } = layout(candles, width, height)
    tipLeft = Math.min(Math.max(0, x(selected.t) + x.bandwidth() / 2 - 90), Math.max(0, width - 196))
  }
  const last = candles[candles.length - 1]
  const summary = last
    ? `${symbol || ''} price chart, ${candles.length} one-second candles from ${formatTime(candles[0].t)} to ${formatTime(last.t)}, last ${formatPrice(last.close)}.`
    : 'Price chart, no data yet.'

  return (
    <div
      className="chart-interactive"
      tabIndex={0}
      role="group"
      aria-label={`${summary} Use left and right arrow keys to inspect candles.`}
      onKeyDown={onKeyDown}
      onMouseMove={(e) => pick(e.clientX)}
      onMouseLeave={() => setSelectedT(null)}
      onBlur={() => setSelectedT(null)}
    >
      <canvas ref={canvasRef} className="chart-canvas" aria-hidden="true" />
      <div className="chart-tooltip" role="status" aria-live="polite" style={{ left: tipLeft, display: selected ? 'block' : 'none' }}>
        {selected && (
          <>
            <div className="tt-time">{formatTime(selected.t)}–{formatTime(selected.t + selected.bucketMs)}</div>
            <div>O {formatPrice(selected.open)} H {formatPrice(selected.high)}</div>
            <div>L {formatPrice(selected.low)} C {formatPrice(selected.close)}</div>
            <div>vol {selected.volume} · {selected.trades} trade{selected.trades === 1 ? '' : 's'}</div>
            <div className={flaggedByBucket.get(selected.t) ? 'tt-flag' : ''}>
              {flaggedByBucket.get(selected.t) || 0} flagged
            </div>
          </>
        )}
      </div>
    </div>
  )
}
