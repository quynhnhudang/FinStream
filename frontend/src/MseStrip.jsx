import { useRef, useEffect } from 'react'
import * as d3 from 'd3'

// Reconstruction-error strip: MSE vs the adaptive threshold, over time.
// Shows how surprised the model was, not just its yes/no anomaly flag.
export default function MseStrip({ points, width, height }) {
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
    const maxVal = d3.max(points, (p) => Math.max(p.mse, p.threshold || 0)) || 1

    const x = d3.scaleLinear()
      .domain([0, Math.max(points.length - 1, 1)])
      .range([margin.left, width - margin.right])

    const y = d3.scaleLinear()
      .domain([0, maxVal * 1.1])
      .range([height - margin.bottom, margin.top])

    ctx.beginPath()
    points.forEach((p, i) => {
      const px = x(i)
      const py = p.threshold ? y(p.threshold) : height
      i === 0 ? ctx.moveTo(px, py) : ctx.lineTo(px, py)
    })
    ctx.lineTo(x(points.length - 1), margin.top)
    ctx.lineTo(x(0), margin.top)
    ctx.closePath()
    ctx.fillStyle = 'rgba(255,61,129,0.06)'
    ctx.fill()

    ctx.beginPath()
    points.forEach((p, i) => {
      if (!p.threshold) return
      const px = x(i)
      const py = y(p.threshold)
      i === 0 ? ctx.moveTo(px, py) : ctx.lineTo(px, py)
    })
    ctx.strokeStyle = 'rgba(255,61,129,0.55)'
    ctx.setLineDash([2, 3])
    ctx.lineWidth = 1
    ctx.stroke()
    ctx.setLineDash([])

    ctx.beginPath()
    points.forEach((p, i) => {
      const px = x(i)
      const py = y(p.mse)
      i === 0 ? ctx.moveTo(px, py) : ctx.lineTo(px, py)
    })
    ctx.strokeStyle = '#8b93a1'
    ctx.lineWidth = 1.25
    ctx.stroke()

    points.forEach((p, i) => {
      if (!p.is_anomaly) return
      const px = x(i)
      const py = y(p.mse)
      ctx.beginPath()
      ctx.arc(px, py, 5, 0, Math.PI * 2)
      ctx.fillStyle = 'rgba(255,61,129,0.25)'
      ctx.fill()
      ctx.beginPath()
      ctx.arc(px, py, 2, 0, Math.PI * 2)
      ctx.fillStyle = '#ff3d81'
      ctx.fill()
    })
  }, [points, width, height])

  return <canvas ref={canvasRef} className="chart-canvas" />
}
