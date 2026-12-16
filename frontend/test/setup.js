import { beforeEach } from 'vitest'
import '@testing-library/jest-dom/vitest'

function makeMockCtx() {
  const noop = () => {}
  return {
    scale: noop,
    clearRect: noop,
    beginPath: noop,
    moveTo: noop,
    lineTo: noop,
    stroke: noop,
    fill: noop,
    fillRect: noop,
    strokeRect: noop,
    fillText: noop,
    arc: noop,
    closePath: noop,
    setLineDash: noop,
    save: noop,
    restore: noop,
    set fillStyle(v) {},
    set strokeStyle(v) {},
    set lineWidth(v) {},
    set font(v) {},
    set textAlign(v) {},
  }
}

beforeEach(() => {
  HTMLCanvasElement.prototype.getContext = () => makeMockCtx()
})
