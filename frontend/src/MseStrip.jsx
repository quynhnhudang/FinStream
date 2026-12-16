import { useRef, useEffect } from 'react'
import * as d3 from 'd3'
import { isFlagged } from './model'

const COLORS = { mse: '#8b93a1', threshold: '#a78bfa', flag: '#a78bfa', surface: '#12161d' }

// Reconstruction error vs the effective threshold (server threshold divided
// by the sensitivity setting), newest on the right. Shows how surprised the
// model was, not just its yes/no flag. The legend is HTML (see App).
export default function MseStrip({ points, width, height, sensitivity = 1 }) {
  const canvasRef = useRef(null)

  useEffect(() => {
    const canvas = canvasRef.current
    if (!canvas || points.length === 0) return
    const dpr = window.devicePixelRatio || 1
    canvas.width = width * dpr
    canvas.height = height * dpr
    canvas.style.width = `${width}px`
    canvas.style.height = `${height}px`
    const ctx = canvas.getContext('2d')
    if (!ctx) return
    ctx.scale(dpr, dpr)
    ctx.clearRect(0, 0, width, height)

    const margin = { top: 6, right: 56, bottom: 6, left: 0 }
    const eff = (p) => (p.threshold == null ? null : p.threshold / sensitivity)
    const maxVal = d3.max(points, (p) => Math.max(p.mse, eff(p) || 0)) || 1
    const x = d3.scaleLinear().domain([0, Math.max(points.length - 1, 1)]).range([margin.left, width - margin.right])
    const y = d3.scaleLinear().domain([0, maxVal * 1.1]).range([height - margin.bottom, margin.top])

    ctx.beginPath()
    let started = false
    points.forEach((p, i) => {
      const t = eff(p)
      if (t == null) return
      started ? ctx.lineTo(x(i), y(t)) : ctx.moveTo(x(i), y(t))
      started = true
    })
    ctx.strokeStyle = COLORS.threshold
    ctx.setLineDash([3, 3])
    ctx.lineWidth = 1.5
    ctx.stroke()
    ctx.setLineDash([])

    ctx.beginPath()
    points.forEach((p, i) => (i === 0 ? ctx.moveTo(x(i), y(p.mse)) : ctx.lineTo(x(i), y(p.mse))))
    ctx.strokeStyle = COLORS.mse
    ctx.lineWidth = 1.5
    ctx.stroke()

    points.forEach((p, i) => {
      if (!isFlagged(p, sensitivity)) return
      ctx.beginPath()
      ctx.arc(x(i), y(p.mse), 4.5, 0, Math.PI * 2)
      ctx.fillStyle = COLORS.surface
      ctx.fill()
      ctx.beginPath()
      ctx.arc(x(i), y(p.mse), 3, 0, Math.PI * 2)
      ctx.fillStyle = COLORS.flag
      ctx.fill()
    })

    ctx.fillStyle = '#6b7280'
    ctx.font = '10px "IBM Plex Mono", monospace'
    ctx.textAlign = 'left'
    ctx.fillText(maxVal.toFixed(2), width - margin.right + 6, margin.top + 8)
    ctx.fillText('0', width - margin.right + 6, height - margin.bottom)
  }, [points, width, height, sensitivity])

  return <canvas ref={canvasRef} className="chart-canvas" aria-hidden="true" />
}
