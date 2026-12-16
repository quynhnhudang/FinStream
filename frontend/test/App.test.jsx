import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import { render, screen, waitFor, cleanup, act, fireEvent, within } from '@testing-library/react'
import App from '../src/App.jsx'

// Minimal mock WebSocket: records the instance so tests can push messages
// into it, simulating the ML service's live broadcast stream.
class MockWebSocket {
  static instances = []
  constructor(url) {
    this.url = url
    this.readyState = 0
    MockWebSocket.instances.push(this)
    setTimeout(() => {
      this.readyState = 1
      this.onopen && this.onopen()
    }, 0)
  }
  send() {}
  close() {
    this.readyState = 3
    this.onclose && this.onclose()
  }
  emit(data) {
    this.onmessage && this.onmessage({ data: JSON.stringify(data) })
  }
}

let fetchMock
beforeEach(() => {
  MockWebSocket.instances = []
  global.WebSocket = MockWebSocket
  global.ResizeObserver = class {
    observe() {}
    disconnect() {}
  }
  fetchMock = vi.fn(async () => ({ ok: true, status: 200, json: async () => ({ items: [], next_cursor: null }) }))
  global.fetch = fetchMock
})

afterEach(() => {
  cleanup()
})

let seq = 0
const T0 = Date.UTC(2026, 0, 1, 12, 0, 0)
function makeTrade(overrides = {}) {
  seq += 1
  return {
    type: 'trade', seq, symbol: 'AAPL', price: 150.25, quantity: 10, side: 'buy',
    timestamp: T0 + seq * 10, mse: 0.01, threshold: 0.05, is_anomaly: false,
    ...overrides,
  }
}

async function openSocket() {
  render(<App />)
  await waitFor(() => expect(MockWebSocket.instances.length).toBeGreaterThanOrEqual(1))
  return MockWebSocket.instances[0]
}

async function send(ws, ...messages) {
  await act(async () => {
    for (const m of messages) ws.emit(m)
    await new Promise((r) => setTimeout(r, 150)) // let the 75 ms throttle flush
  })
}

const flaggedCount = () => screen.getByTestId('flagged-count').textContent
const tradeCount = () => screen.getByTestId('trade-count').textContent

describe('App', () => {
  it('mounts without crashing and shows the disconnected state initially', () => {
    render(<App />)
    expect(screen.getByText(/FINSTREAM/)).toBeInTheDocument()
    expect(screen.getByText(/RECONNECTING/)).toBeInTheDocument()
  })

  it('shows LIVE once the websocket opens', async () => {
    render(<App />)
    await waitFor(() => expect(screen.getByText('LIVE')).toBeInTheDocument())
  })

  it('renders a symbol selector, chart and trade tape once trades arrive', async () => {
    const ws = await openSocket()
    await send(ws, ...Array.from({ length: 5 }, (_, i) => makeTrade({ price: 150 + i * 0.1 })))

    expect(screen.getByLabelText('Symbol')).toBeInTheDocument()
    expect(screen.getAllByText('AAPL').length).toBeGreaterThan(0)
    expect(tradeCount()).toBe('5')
    const tape = screen.getByRole('region', { name: /trade tape/i })
    expect(within(tape).getAllByRole('row')).toHaveLength(6) // header + 5
  })

  it('adds an anomaly to the feed, the counter and the tape (marked with text)', async () => {
    const ws = await openSocket()
    await send(ws,
      makeTrade({ price: 150 }),
      makeTrade({ price: 999.99, quantity: 9999, mse: 500, threshold: 10, is_anomaly: true }))

    expect(screen.getAllByText('999.99').length).toBeGreaterThan(0)
    expect(screen.getByText(/qty\s+9999/)).toBeInTheDocument()
    expect(flaggedCount()).toBe('1')
    const tape = screen.getByRole('region', { name: /trade tape/i })
    expect(within(tape).getAllByText('anomaly', { exact: false })).toHaveLength(1)
  })

  it('sensitivity slider rescales the threshold and re-flags retained trades', async () => {
    const ws = await openSocket()
    // threshold 10: mse 6 is flagged only at s >= 10/6 ~ 1.67; mse 11 is flagged at s = 1
    await send(ws, makeTrade({ mse: 6, threshold: 10 }), makeTrade({ mse: 11, threshold: 10, is_anomaly: true }),
      makeTrade({ mse: 1, threshold: 10 }))
    expect(flaggedCount()).toBe('1')

    const slider = screen.getByRole('slider', { name: /sensitivity/i })
    fireEvent.change(slider, { target: { value: '2' } })
    expect(flaggedCount()).toBe('2')
    expect(slider).toHaveAttribute('aria-valuetext', expect.stringContaining('0.50'))

    fireEvent.change(slider, { target: { value: '0.5' } })
    expect(flaggedCount()).toBe('0')
  })

  it('pause queues updates and resume applies them (button and P shortcut)', async () => {
    const ws = await openSocket()
    await send(ws, makeTrade())
    expect(tradeCount()).toBe('1')

    fireEvent.click(screen.getByRole('button', { name: 'Pause' }))
    await send(ws, makeTrade(), makeTrade())
    expect(tradeCount()).toBe('1')
    const resume = screen.getByRole('button', { name: /Resume \(2 queued\)/ })
    expect(resume).toHaveAttribute('aria-pressed', 'true')

    fireEvent.click(resume)
    expect(tradeCount()).toBe('3')

    fireEvent.keyDown(window, { key: 'p' })
    await send(ws, makeTrade())
    expect(tradeCount()).toBe('3')
    expect(screen.getByRole('button', { name: /Resume \(1 queued\)/ })).toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'p' })
    expect(tradeCount()).toBe('4')

    // typing "p" into a form control must not toggle
    fireEvent.keyDown(screen.getByRole('slider'), { key: 'p' })
    expect(screen.getByRole('button', { name: 'Pause' })).toBeInTheDocument()
  })

  it('renders the depth ladder from depth messages', async () => {
    const ws = await openSocket()
    await send(ws, makeTrade(),
      { type: 'depth', symbol: 'AAPL', seq: 99, bids: [[150.2, 300], [150.1, 50]], asks: [[150.3, 120]] })
    const depth = screen.getByRole('region', { name: /depth/i })
    expect(within(depth).getByText('150.20')).toBeInTheDocument()
    expect(within(depth).getByText('300')).toBeInTheDocument()
    expect(within(depth).getByText('150.30')).toBeInTheDocument()
    expect(within(depth).getByText(/spread 0\.10/)).toBeInTheDocument()
  })

  it('per-symbol rate table lists symbols and selects one', async () => {
    const ws = await openSocket()
    await send(ws, makeTrade({ symbol: 'AAPL' }), makeTrade({ symbol: 'MSFT', mse: 50, threshold: 10, is_anomaly: true }),
      makeTrade({ symbol: 'MSFT' }))
    const rates = screen.getByRole('region', { name: /anomaly rate/i })
    const msft = within(rates).getByRole('button', { name: 'MSFT' })
    expect(within(rates).getByText('50.0%')).toBeInTheDocument()
    fireEvent.click(msft)
    expect(msft).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByLabelText('Symbol')).toHaveValue('MSFT')
  })

  it('candle chart tooltip is reachable by keyboard', async () => {
    const ws = await openSocket()
    await send(ws, makeTrade({ price: 150, timestamp: T0 }), makeTrade({ price: 151, timestamp: T0 + 100 }),
      makeTrade({ price: 149, timestamp: T0 + 1200, mse: 50, threshold: 10, is_anomaly: true }))
    const chart = screen.getByRole('group', { name: /price chart/i })
    chart.focus()
    fireEvent.keyDown(chart, { key: 'Home' })
    const tip = chart.querySelector('.chart-tooltip')
    expect(tip).toHaveTextContent('O 150.00 H 151.00')
    expect(tip).toHaveTextContent('2 trades')
    expect(tip).toHaveTextContent('0 flagged')
    fireEvent.keyDown(chart, { key: 'ArrowRight' })
    expect(tip).toHaveTextContent('1 flagged')
    fireEvent.keyDown(chart, { key: 'Escape' })
    expect(tip).not.toBeVisible()
  })

  it('loads anomaly history for the active symbol from the REST API', async () => {
    const ws = await openSocket()
    await send(ws, makeTrade())
    await waitFor(() => expect(fetchMock).toHaveBeenCalled())
    expect(fetchMock.mock.calls.at(-1)[0]).toMatch(/\/api\/anomalies\?limit=25&symbol=AAPL$/)
  })

  it('does not crash when receiving malformed JSON', async () => {
    const ws = await openSocket()
    expect(() => ws.onmessage({ data: '{not valid json' })).not.toThrow()
  })
})
