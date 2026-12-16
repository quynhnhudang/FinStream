// Per-symbol trades/min and share of trades flagged over the last minute,
// at the current sensitivity. Each symbol is a button that selects it.
export default function SymbolRates({ rates, active, onSelect }) {
  return (
    <section className="panel rates" aria-labelledby="rates-title">
      <h2 id="rates-title" className="panel-title">anomaly rate <span className="dim">last 60 s</span></h2>
      {rates.length === 0 ? (
        <div className="feed-empty">Waiting for trades</div>
      ) : (
        <table className="grid-table">
          <caption className="sr-only">Anomaly rate per symbol over the last minute</caption>
          <thead>
            <tr><th scope="col">symbol</th><th scope="col" className="r">trades/min</th><th scope="col" className="r">flagged</th><th scope="col" className="r">rate</th></tr>
          </thead>
          <tbody>
            {rates.map((r) => (
              <tr key={r.symbol} className={r.symbol === active ? 'active' : ''}>
                <td>
                  <button type="button" className="link-button" aria-pressed={r.symbol === active} onClick={() => onSelect(r.symbol)}>
                    {r.symbol}
                  </button>
                </td>
                <td className="r">{Math.round(r.perMin)}</td>
                <td className="r">{r.flagged}</td>
                <td className="r">
                  <span className="rate-bar" aria-hidden="true"><span style={{ width: `${Math.min(100, r.rate * 100)}%` }} /></span>
                  {(r.rate * 100).toFixed(1)}%
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  )
}
