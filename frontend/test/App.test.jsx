import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { render, screen, waitFor, cleanup, act } from '@testing-library/react'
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

beforeEach(() => {
  MockWebSocket.instances = []
  global.WebSocket = MockWebSocket
  global.ResizeObserver = class {
    observe() {}
    disconnect() {}
  }
})

afterEach(() => {
  cleanup()
})

function makeTrade(overrides = {}) {
  return {
    type: 'trade',
    symbol: 'AAPL',
    price: 150.25,
    quantity: 10,
    timestamp: Date.now(),
    mse: 0.01,
    threshold: 0.05,
    is_anomaly: false,
    ...overrides,
  }
}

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

  it('renders a symbol selector and chart once trades start arriving', async () => {
    render(<App />)
    await waitFor(() => expect(MockWebSocket.instances.length).toBeGreaterThanOrEqual(1))
    const ws = MockWebSocket.instances[0]

    await act(async () => {
      for (let i = 0; i < 5; i++) {
        ws.emit(makeTrade({ price: 150 + i * 0.1, timestamp: Date.now() + i * 200 }))
      }
      await new Promise((r) => setTimeout(r, 150)) // let the 75ms throttle flush
    })

    expect(screen.getByRole('combobox')).toBeInTheDocument()
    expect(screen.getAllByText('AAPL').length).toBeGreaterThan(0)
  })

  it('adds an anomaly to the feed and updates the anomaly counter', async () => {
    render(<App />)
    await waitFor(() => expect(MockWebSocket.instances.length).toBeGreaterThanOrEqual(1))
    const ws = MockWebSocket.instances[0]

    await act(async () => {
      ws.emit(makeTrade({ price: 150, is_anomaly: false }))
      ws.emit(makeTrade({ price: 999.99, quantity: 9999, mse: 500, threshold: 10, is_anomaly: true }))
      await new Promise((r) => setTimeout(r, 150))
    })

    expect(screen.getAllByText('999.99').length).toBeGreaterThan(0)
    expect(screen.getByText(/qty\s+9999/)).toBeInTheDocument()
    const anomalyStat = screen.getByText('anomalies').parentElement.querySelector('.value')
    expect(anomalyStat.textContent).toBe('1')
  })

  it('does not crash when receiving malformed JSON', async () => {
    render(<App />)
    await waitFor(() => expect(MockWebSocket.instances.length).toBeGreaterThanOrEqual(1))
    const ws = MockWebSocket.instances[0]
    expect(() => ws.onmessage({ data: '{not valid json' })).not.toThrow()
  })
})
