import { formatPrice } from './model'

// Top-of-book ladder from the server's "depth" messages (rebuilt from engine
// events by ml_service). Bars show size relative to the largest level shown.
export default function DepthLadder({ depth, symbol }) {
  const bids = depth?.bids || []
  const asks = depth?.asks || []
  const rows = Math.max(bids.length, asks.length)
  const maxQty = Math.max(1, ...bids.map((l) => l[1]), ...asks.map((l) => l[1]))
  const spread = bids.length && asks.length ? asks[0][0] - bids[0][0] : null

  return (
    <section className="panel depth" aria-labelledby="depth-title">
      <h2 id="depth-title" className="panel-title">
        depth <span className="dim">{symbol || ''}</span>
        <span className="dim right">{spread != null ? `spread ${spread.toFixed(2)}` : ''}</span>
      </h2>
      {rows === 0 ? (
        <div className="feed-empty">No resting orders yet</div>
      ) : (
        <table className="ladder">
          <caption className="sr-only">
            Order book for {symbol}: top {rows} price levels. Best bid {bids[0] ? formatPrice(bids[0][0]) : 'none'},
            best ask {asks[0] ? formatPrice(asks[0][0]) : 'none'}.
          </caption>
          <thead>
            <tr><th scope="col">bid qty</th><th scope="col">bid</th><th scope="col">ask</th><th scope="col">ask qty</th></tr>
          </thead>
          <tbody>
            {Array.from({ length: rows }, (_, i) => {
              const b = bids[i]
              const a = asks[i]
              return (
                <tr key={i}>
                  <td className="qty bid-qty">
                    {b && <span className="bar bid-bar" style={{ width: `${(b[1] / maxQty) * 100}%` }} />}
                    <span className="num">{b ? b[1] : ''}</span>
                  </td>
                  <td className="px bid-px">{b ? formatPrice(b[0]) : ''}</td>
                  <td className="px ask-px">{a ? formatPrice(a[0]) : ''}</td>
                  <td className="qty ask-qty">
                    {a && <span className="bar ask-bar" style={{ width: `${(a[1] / maxQty) * 100}%` }} />}
                    <span className="num">{a ? a[1] : ''}</span>
                  </td>
                </tr>
              )
            })}
          </tbody>
        </table>
      )}
    </section>
  )
}
