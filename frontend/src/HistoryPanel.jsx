import { useCallback, useEffect, useState } from 'react'
import { API_URL, apiHeaders } from './config'
import { formatPrice } from './model'

// Persisted anomalies from GET /api/anomalies (newest first, cursor paging).
export default function HistoryPanel({ symbol, apiUrl = API_URL, fetchImpl }) {
  const [scope, setScope] = useState('symbol')   // 'symbol' | 'all'
  const [items, setItems] = useState([])
  const [cursor, setCursor] = useState(null)
  const [state, setState] = useState('idle')     // idle | loading | error
  const [error, setError] = useState('')
  const doFetch = fetchImpl || ((...a) => fetch(...a))

  const load = useCallback(async (append, fromCursor) => {
    setState('loading')
    const params = new URLSearchParams({ limit: '25' })
    if (scope === 'symbol' && symbol) params.set('symbol', symbol)
    if (append && fromCursor) params.set('cursor', fromCursor)
    try {
      const res = await doFetch(`${apiUrl}/api/anomalies?${params}`, { headers: apiHeaders() })
      if (!res.ok) {
        const msg = res.status === 401 ? 'not authorized (check the API token)'
          : res.status === 503 ? 'database unavailable' : `HTTP ${res.status}`
        throw new Error(msg)
      }
      const body = await res.json()
      setItems((prev) => (append ? prev.concat(body.items) : body.items))
      setCursor(body.next_cursor)
      setState('idle')
    } catch (e) {
      setError(e.message || 'request failed')
      setState('error')
    }
  }, [apiUrl, scope, symbol])   // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (scope === 'all' || symbol) load(false, null)
  }, [load, scope, symbol])

  return (
    <section className="panel history" aria-labelledby="history-title" aria-busy={state === 'loading'}>
      <div className="panel-head">
        <h2 id="history-title" className="panel-title">anomaly history <span className="dim">postgres</span></h2>
        <div className="controls">
          <select aria-label="History scope" value={scope} onChange={(e) => setScope(e.target.value)} className="small-select">
            <option value="symbol">{symbol || 'symbol'}</option>
            <option value="all">all symbols</option>
          </select>
          <button type="button" className="small-button" onClick={() => load(false, null)}>refresh</button>
        </div>
      </div>
      {state === 'error' && <div className="error" role="alert">Could not load history: {error}</div>}
      {items.length === 0 && state !== 'error' && (
        <div className="feed-empty">{state === 'loading' ? 'Loading…' : 'No stored anomalies'}</div>
      )}
      {items.length > 0 && (
        <div className="scroll">
          <table className="grid-table">
            <caption className="sr-only">Stored anomalies, newest first</caption>
            <thead>
              <tr>
                <th scope="col">detected</th><th scope="col">symbol</th><th scope="col" className="r">price</th>
                <th scope="col" className="r">qty</th><th scope="col" className="r">mse / thr</th><th scope="col">traders</th>
              </tr>
            </thead>
            <tbody>
              {items.map((a) => (
                <tr key={a.id}>
                  <td>{new Date(a.timestamp).toLocaleTimeString([], { hour12: false })}</td>
                  <td>{a.symbol}</td>
                  <td className="r">{formatPrice(a.price)}</td>
                  <td className="r">{a.quantity}</td>
                  <td className="r">{a.mse.toFixed(2)} / {a.threshold.toFixed(2)}</td>
                  <td>{a.resting_trader ?? '—'} ↔ {a.incoming_trader ?? '—'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {cursor && (
        <button type="button" className="small-button more" disabled={state === 'loading'} onClick={() => load(true, cursor)}>
          load more
        </button>
      )}
    </section>
  )
}
