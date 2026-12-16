import { describe, it, expect, afterEach, vi } from 'vitest'
import { render, screen, waitFor, cleanup, fireEvent } from '@testing-library/react'
import HistoryPanel from '../src/HistoryPanel.jsx'

afterEach(() => cleanup())

const row = (id, symbol = 'AAPL') => ({
  id, symbol, price: 100 + id, quantity: id, timestamp: '2026-01-01T12:00:00Z', mse: 12.5, threshold: 5,
  resting_trader: 'T1', incoming_trader: 'T2',
})
const reply = (body, status = 200) => ({ ok: status < 400, status, json: async () => body })

describe('HistoryPanel', () => {
  it('fetches the first page, then the next one with the cursor', async () => {
    const fetchImpl = vi.fn()
      .mockResolvedValueOnce(reply({ items: [row(1), row(2)], next_cursor: 'CUR1' }))
      .mockResolvedValueOnce(reply({ items: [row(3)], next_cursor: null }))
    render(<HistoryPanel symbol="AAPL" apiUrl="http://api" fetchImpl={fetchImpl} />)

    await waitFor(() => expect(screen.getByText('101.00')).toBeInTheDocument())
    expect(fetchImpl.mock.calls[0][0]).toBe('http://api/api/anomalies?limit=25&symbol=AAPL')

    fireEvent.click(screen.getByRole('button', { name: /load more/i }))
    await waitFor(() => expect(screen.getByText('103.00')).toBeInTheDocument())
    expect(fetchImpl.mock.calls[1][0]).toBe('http://api/api/anomalies?limit=25&symbol=AAPL&cursor=CUR1')
    expect(screen.getByText('101.00')).toBeInTheDocument()  // appended, not replaced
    expect(screen.queryByRole('button', { name: /load more/i })).not.toBeInTheDocument()
  })

  it('switching scope to all symbols drops the symbol filter', async () => {
    const fetchImpl = vi.fn().mockResolvedValue(reply({ items: [row(1, 'MSFT')], next_cursor: null }))
    render(<HistoryPanel symbol="AAPL" apiUrl="http://api" fetchImpl={fetchImpl} />)
    await waitFor(() => expect(fetchImpl).toHaveBeenCalledTimes(1))
    fireEvent.change(screen.getByLabelText('History scope'), { target: { value: 'all' } })
    await waitFor(() => expect(fetchImpl).toHaveBeenCalledTimes(2))
    expect(fetchImpl.mock.calls[1][0]).toBe('http://api/api/anomalies?limit=25')
  })

  it('shows an error for 401 and 503', async () => {
    const fetchImpl = vi.fn().mockResolvedValueOnce(reply({}, 401)).mockResolvedValueOnce(reply({}, 503))
    render(<HistoryPanel symbol="AAPL" apiUrl="http://api" fetchImpl={fetchImpl} />)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent(/not authorized/))
    fireEvent.click(screen.getByRole('button', { name: 'refresh' }))
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent(/database unavailable/))
  })
})
