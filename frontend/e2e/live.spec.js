import { test, expect } from '@playwright/test'

// Runs only via playwright.live.config.js against a real stack: generator ->
// engine -> ml_service (WS + REST) -> this page. Nothing is mocked.
test.skip(!process.env.E2E_WS_URL, 'needs a running stack (scripts/e2e_local.sh DASHBOARD=1)')

test('dashboard shows live trades, depth and stored anomalies', async ({ page }) => {
  const errors = []
  page.on('pageerror', (e) => errors.push(String(e)))
  await page.goto('/')
  await expect(page.getByText('LIVE')).toBeVisible({ timeout: 15_000 })
  await expect.poll(async () => Number(await page.getByTestId('trade-count').textContent()), { timeout: 20_000 })
    .toBeGreaterThan(20)

  // depth ladder fed by real engine events through ml_service's DepthTracker
  const depth = page.getByRole('region', { name: /depth/i })
  await expect(depth.locator('tbody tr').first()).toBeVisible({ timeout: 15_000 })
  await expect(depth.getByText(/spread \d+\.\d\d/)).toBeVisible()

  const tape = page.getByRole('region', { name: /trade tape/i })
  await expect(tape.locator('tbody tr').first()).toBeVisible()

  // history comes from Postgres via the authenticated REST API; refresh until rows exist
  const history = page.getByRole('region', { name: /anomaly history/i })
  await history.getByLabel('History scope').selectOption('all')
  await expect.poll(async () => {
    await history.getByRole('button', { name: 'refresh' }).click()
    await page.waitForTimeout(500)
    return history.locator('tbody tr').count()
  }, { timeout: 25_000 }).toBeGreaterThan(0)
  await expect(history.getByRole('alert')).toHaveCount(0)

  await page.screenshot({ path: 'test-results/live-dashboard.png', fullPage: true })
  expect(errors).toEqual([])
})
