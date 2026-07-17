import { useRef, useEffect } from 'react'
import * as d3 from 'd3'

// Candles + volume on a canvas -- SVG chokes on this many nodes at high
// tick rates, canvas is one imperative paint per frame instead.
export default function CandlestickChart({ candles, anomalyMarkers, width, height }) {
  const canvasRef = useRef(null)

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

    const margin = { top: 8, right: 56, bottom: 4, left: 0 }
    const volumeHeight = 44
    const priceHeight = height - volumeHeight - margin.top - margin.bottom

    const x = d3.scaleBand()
      .domain(candles.map((d) => d.t))
      .range([margin.left, width - margin.right])
      .padding(0.35)

    const yMin = d3.min(candles, (d) => d.low)
    const yMax = d3.max(candles, (d) => d.high)
    const pad = (yMax - yMin) * 0.08 || 1
    const y = d3.scaleLinear()
      .domain([yMin - pad, yMax + pad])
      .range([margin.top + priceHeight, margin.top])

    const yVol = d3.scaleLinear()
      .domain([0, d3.max(candles, (d) => d.volume) || 1])
      .range([height - margin.bottom, margin.top + priceHeight + 8])

    ctx.strokeStyle = '#1e242c'
    ctx.lineWidth = 1
    for (const tick of y.ticks(4)) {
      const yy = Math.round(y(tick)) + 0.5
      ctx.beginPath()
      ctx.moveTo(margin.left, yy)
      ctx.lineTo(width - margin.right, yy)
      ctx.stroke()
      ctx.fillStyle = '#6b7280'
      ctx.font = '10px "IBM Plex Mono", monospace'
      ctx.textAlign = 'left'
      ctx.fillText(tick.toFixed(2), width - margin.right + 6, yy + 3)
    }

    const bw = x.bandwidth()

    for (const d of candles) {
      const cx = x(d.t) + bw / 2
      const up = d.close >= d.open
      ctx.strokeStyle = up ? '#3ddc97' : '#ff6b6b'
      ctx.fillStyle = up ? '#3ddc97' : '#ff6b6b'

      ctx.beginPath()
      ctx.moveTo(cx, y(d.high))
      ctx.lineTo(cx, y(d.low))
      ctx.lineWidth = 1
      ctx.stroke()

      const bodyTop = y(Math.max(d.open, d.close))
      const bodyBottom = y(Math.min(d.open, d.close))
      ctx.fillRect(x(d.t), bodyTop, bw, Math.max(1, bodyBottom - bodyTop))

      ctx.fillStyle = up ? 'rgba(61,220,151,0.45)' : 'rgba(255,107,107,0.45)'
      const volTop = yVol(d.volume)
      ctx.fillRect(x(d.t), volTop, bw, height - margin.bottom - volTop)
    }

    // magenta anomaly dots -- a color no candle ever uses, so they never get lost
    for (const m of anomalyMarkers) {
      const bucket = candles.find((c) => m.timestamp >= c.t && m.timestamp < c.t + c.bucketMs)
      if (!bucket) continue
      const cx = x(bucket.t) + bw / 2
      const cy = y(m.price)

      ctx.beginPath()
      ctx.arc(cx, cy, 8, 0, Math.PI * 2)
      ctx.fillStyle = 'rgba(255,61,129,0.18)'
      ctx.fill()

      ctx.beginPath()
      ctx.arc(cx, cy, 3.2, 0, Math.PI * 2)
      ctx.fillStyle = '#ff3d81'
      ctx.fill()
    }
  }, [candles, anomalyMarkers, width, height])

  return <canvas ref={canvasRef} className="chart-canvas" />
}
