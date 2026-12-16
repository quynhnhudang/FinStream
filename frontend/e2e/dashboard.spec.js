import { test, expect } from '@playwright/test'

// A scripted feed: two symbols, 1 s candles over ~6 s, a few anomalies, and
// depth snapshots, sent once the dashboard connects.
const T0 = Date.UTC(2026, 0, 1, 12, 0, 0)
function feed() {
  const out = []
  let seq = 0
  for (let i = 0; i < 120; i++) {
    for (const [symbol, base] of [['AAPL', 150], ['MSFT', 410]]) {
      seq += 1
      const anomalous = i % 37 === 20
      out.push({
        type: 'trade', seq, symbol, side: i % 2 ? 'buy' : 'sell',
        price: +(base + Math.sin(i / 7) * 0.8 + (anomalous ? 3 : 0)).toFixed(2),
        quantity: anomalous ? 5000 : 10 + (i % 9) * 5,
        timestamp: T0 + i * 50, mse: anomalous ? 40 : 1 + (i % 5) * 0.8, threshold: 8, is_anomaly: anomalous,
      })
    }
  }
  out.push({ type: 'depth', symbol: 'AAPL', seq, bids: [[150.1, 300], [150.0, 120]], asks: [[150.2, 80], [150.3, 500]] })
  out.push({ type: 'depth', symbol: 'MSFT', seq, bids: [[409.9, 40]], asks: [[410.1, 60]] })
  return out
}

const historyRow = (id) => ({
  id, symbol: 'AAPL', price: 150 + id / 100, quantity: id, mse: 30, threshold: 8,
  timestamp: '2026-01-01T12:00:00Z', resting_trader: 'T1', incoming_trader: 'T9',
})

test.beforeEach(async ({ page }) => {
  page.on('pageerror', (err) => { throw err })
  await page.routeWebSocket(/127\.0\.0\.1:18765/, (ws) => {
    const url = new URL(ws.url())
    if (url.searchParams.get('token') !== 'e2e-token') { ws.close({ code: 4001 }); return }
    for (const m of feed()) ws.send(JSON.stringify(m))
  })
  await page.route(/127\.0\.0\.1:18080\/api\/anomalies/, async (route) => {
    const req = route.request()
    expect(req.headers().authorization).toBe('Bearer e2e-token')
    const cursor = new URL(req.url()).searchParams.get('cursor')
    const body = cursor ? { items: [historyRow(3)], next_cursor: null } : { items: [historyRow(1), historyRow(2)], next_cursor: 'c1' }
    await route.fulfill({ json: body })
  })
})

test('live view: chart, depth, tape, rates, history', async ({ page }) => {
  await page.goto('/')
  await expect(page.getByText('LIVE')).toBeVisible()
  await expect(page.getByTestId('trade-count')).toHaveText('240')
  await expect(page.getByTestId('flagged-count')).toHaveText('6')

  // the chart canvas actually painted something
  const painted = await page.locator('.chart-canvas').first().evaluate((c) => {
    const d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data
    let n = 0
    for (let i = 3; i < d.length; i += 4) if (d[i] > 0) n++
    return n
  })
  expect(painted).toBeGreaterThan(1000)

  const depth = page.getByRole('region', { name: /depth/i })
  await expect(depth.getByText('spread 0.10')).toBeVisible()
  await expect(depth.getByRole('row')).toHaveCount(3)

  const tape = page.getByRole('region', { name: /trade tape/i })
  await expect(tape.getByRole('row')).toHaveCount(41)   // header + 40 newest

  const rates = page.getByRole('region', { name: /anomaly rate/i })
  await rates.getByRole('button', { name: 'MSFT' }).click()
  await expect(page.getByLabel('Symbol', { exact: true })).toHaveValue('MSFT')
  await expect(depth.getByRole('cell', { name: '409.90' })).toBeVisible()
  await page.getByLabel('Symbol', { exact: true }).selectOption('AAPL')

  const history = page.getByRole('region', { name: /anomaly history/i })
  await expect(history.getByText('150.01')).toBeVisible()
  await history.getByRole('button', { name: /load more/i }).click()
  await expect(history.getByText('150.03')).toBeVisible()
  await expect(history.getByRole('button', { name: /load more/i })).toHaveCount(0)

  await page.screenshot({ path: 'test-results/dashboard.png', fullPage: true })
})

test('keyboard: chart tooltip, sensitivity slider, pause shortcut', async ({ page }) => {
  await page.goto('/')
  await expect(page.getByTestId('trade-count')).toHaveText('240')

  // Tab order reaches the chart; arrows move the inspected candle
  const chart = page.getByRole('group', { name: /price chart/i })
  for (let i = 0; i < 15 && !(await chart.evaluate((el) => el === document.activeElement)); i++) {
    await page.keyboard.press('Tab')
  }
  await expect(chart).toBeFocused()
  await page.keyboard.press('Home')
  const tip = chart.locator('.chart-tooltip')
  await expect(tip).toBeVisible()
  await expect(tip).toContainText('12:00:00')
  await expect(tip).toContainText('20 trades')
  await page.keyboard.press('ArrowRight')
  await expect(tip).toContainText('12:00:01')
  await page.screenshot({ path: 'test-results/tooltip.png' })
  await page.keyboard.press('Escape')
  await expect(tip).toBeHidden()

  // slider: End = 2.0x halves the threshold (8 -> 4): the 24 mse-4.2 trades per
  // symbol (i % 5 == 4) now count too, plus 2 anomalies not among them: 2 x 26
  const slider = page.getByRole('slider', { name: /sensitivity/i })
  await slider.focus()
  await page.keyboard.press('End')
  await expect(page.locator('output.control-value')).toHaveText('2.00×')
  await expect(page.getByTestId('flagged-count')).toHaveText('52')
  await page.keyboard.press('Home')
  await expect(page.getByTestId('flagged-count')).toHaveText('6')

  // "p" toggles pause when focus is not in a form control
  await chart.focus()
  await page.keyboard.press('p')
  await expect(page.getByRole('button', { name: /Resume \(0 queued\)/ })).toHaveAttribute('aria-pressed', 'true')
  await page.keyboard.press('p')
  await expect(page.getByRole('button', { name: 'Pause' })).toBeVisible()
})
