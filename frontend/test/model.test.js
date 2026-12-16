import { describe, it, expect } from 'vitest'
import { addToCandles, anomalyFeed, countFlagged, isFlagged, pushBounded, symbolRates } from '../src/model'

const tr = (o) => ({ symbol: 'A', price: 10, quantity: 1, timestamp: 0, mse: 1, threshold: 2, is_anomaly: false, ...o })

describe('model', () => {
  it('isFlagged scales the threshold by 1/sensitivity and falls back to the server flag', () => {
    expect(isFlagged(tr({ mse: 1, threshold: 2 }), 1)).toBe(false)
    expect(isFlagged(tr({ mse: 1, threshold: 2 }), 2.5)).toBe(true)   // 2/2.5 = 0.8
    expect(isFlagged(tr({ mse: 3, threshold: 2 }), 0.5)).toBe(false)  // 2/0.5 = 4
    expect(isFlagged(tr({ threshold: null, is_anomaly: true }), 0.5)).toBe(true)
    expect(isFlagged(tr({ threshold: null, is_anomaly: false }), 2)).toBe(false)
  })

  it('addToCandles aggregates per second, ignores late buckets and caps length', () => {
    let c = []
    c = addToCandles(c, tr({ timestamp: 1000, price: 10, quantity: 2 }))
    c = addToCandles(c, tr({ timestamp: 1500, price: 12, quantity: 3 }))
    c = addToCandles(c, tr({ timestamp: 1999, price: 9, quantity: 1 }))
    expect(c).toEqual([{ t: 1000, bucketMs: 1000, open: 10, high: 12, low: 9, close: 9, volume: 6, trades: 3 }])
    c = addToCandles(c, tr({ timestamp: 2100, price: 11 }))
    expect(c).toHaveLength(2)
    expect(addToCandles(c, tr({ timestamp: 1200 }))).toBe(c)
    let many = []
    for (let i = 0; i < 10; i++) many = addToCandles(many, tr({ timestamp: i * 1000 }), 1000, 4)
    expect(many.map((x) => x.t)).toEqual([6000, 7000, 8000, 9000])
  })

  it('pushBounded keeps the newest items', () => {
    expect(pushBounded([1, 2, 3], [4, 5], 3)).toEqual([3, 4, 5])
  })

  it('symbolRates counts the last window relative to the newest trade', () => {
    const by = {
      B: [tr({ timestamp: 0, mse: 5 }), tr({ timestamp: 70_000 }), tr({ timestamp: 80_000, mse: 5 })],
      A: [tr({ timestamp: 75_000 })],
    }
    const rates = symbolRates(by, 1, 60_000)
    expect(rates.map((r) => r.symbol)).toEqual(['A', 'B'])
    expect(rates[1]).toMatchObject({ trades: 2, flagged: 1, rate: 0.5, perMin: 2 })  // ts 0 is outside the window
    expect(rates[0]).toMatchObject({ trades: 1, flagged: 0, rate: 0 })
  })

  it('anomalyFeed is newest first across symbols and countFlagged agrees', () => {
    const by = {
      A: [tr({ seq: 1, mse: 5 }), tr({ seq: 4, mse: 5 })],
      B: [tr({ seq: 2 }), tr({ seq: 3, mse: 5 })],
    }
    expect(anomalyFeed(by, 1, 10).map((t) => t.seq)).toEqual([4, 3, 1])
    expect(anomalyFeed(by, 1, 2).map((t) => t.seq)).toEqual([4, 3])
    expect(countFlagged(by, 1)).toBe(3)
    expect(countFlagged(by, 3)).toBe(4)   // threshold 2/3: mse 1 now flagged
  })
})
