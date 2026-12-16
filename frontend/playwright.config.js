// Browser end-to-end tests (npm run test:e2e). They run the production
// build under `vite preview` with the WebSocket and REST API mocked by
// Playwright, so they need no backend. scripts/e2e_local.sh covers the
// real pipeline.
import { defineConfig, devices } from '@playwright/test'

const PORT = 4173
export default defineConfig({
  testDir: './e2e',
  testIgnore: 'live.spec.js',   // playwright.live.config.js runs that one
  timeout: 30_000,
  retries: 0,
  reporter: [['list']],
  use: { baseURL: `http://127.0.0.1:${PORT}`, trace: 'retain-on-failure' },
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'], viewport: { width: 1400, height: 1000 }, timezoneId: 'UTC' } }],
  webServer: {
    command: `npx vite build && npx vite preview --host 127.0.0.1 --port ${PORT} --strictPort`,
    url: `http://127.0.0.1:${PORT}`,
    reuseExistingServer: false,
    timeout: 120_000,
    env: {
      VITE_WS_URL: 'ws://127.0.0.1:18765',   // intercepted by page.routeWebSocket
      VITE_API_URL: 'http://127.0.0.1:18080', // intercepted by page.route
      VITE_WS_TOKEN: 'e2e-token',
    },
  },
})
