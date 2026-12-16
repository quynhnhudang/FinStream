import { formatPrice, formatTime, isFlagged } from './model'

// Most recent trades for the active symbol, newest first. Flagged rows are
// marked with a flag glyph and "anomaly" text for screen readers, not color alone.
export default function TradeTape({ trades, sensitivity, symbol, limit = 40 }) {
  const rows = trades.slice(-limit).reverse()
  return (
    <section className="panel tape" aria-labelledby="tape-title">
      <h2 id="tape-title" className="panel-title">trade tape <span className="dim">{symbol || ''}</span></h2>
      {rows.length === 0 ? (
        <div className="feed-empty">No trades yet</div>
      ) : (
        <div className="scroll">
          <table className="grid-table">
            <caption className="sr-only">Last {rows.length} trades for {symbol}, newest first</caption>
            <thead>
              <tr>
                <th scope="col">time</th><th scope="col">side</th><th scope="col" className="r">price</th>
                <th scope="col" className="r">qty</th><th scope="col" className="r">mse</th><th scope="col"><span className="sr-only">flag</span></th>
              </tr>
            </thead>
            <tbody>
              {rows.map((t) => {
                const flagged = isFlagged(t, sensitivity)
                return (
                  <tr key={t.seq ?? `${t.timestamp}-${t.price}-${t.quantity}`} className={flagged ? 'flagged' : ''}>
                    <td>{formatTime(t.timestamp, true)}</td>
                    <td className={t.side === 'buy' ? 'buy' : 'sell'}>{t.side === 'buy' ? 'BUY' : t.side === 'sell' ? 'SELL' : '—'}</td>
                    <td className="r">{formatPrice(t.price)}</td>
                    <td className="r">{t.quantity}</td>
                    <td className="r">{t.mse.toFixed(2)}</td>
                    <td>{flagged ? <span className="flag" title="anomaly">⚑<span className="sr-only"> anomaly</span></span> : ''}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}
