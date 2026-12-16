// The dashboard against a real running stack (started by
// scripts/e2e_local.sh with DASHBOARD=1, which sets the E2E_* variables).
import { defineConfig, devices } from '@playwright/test'

const PORT = Number(process.env.DASH_PORT || 4174)
export default defineConfig({
  testDir: './e2e',
  testMatch: 'live.spec.js',
  timeout: 60_000,
  reporter: [['list']],
  use: { baseURL: `http://127.0.0.1:${PORT}` },
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'], viewport: { width: 1400, height: 1000 } } }],
  webServer: {
    command: `npx vite build --outDir dist-live && npx vite preview --outDir dist-live --host 127.0.0.1 --port ${PORT} --strictPort`,
    url: `http://127.0.0.1:${PORT}`,
    reuseExistingServer: false,
    timeout: 120_000,
    env: {
      VITE_WS_URL: process.env.E2E_WS_URL,
      VITE_API_URL: process.env.E2E_API_URL,
      VITE_WS_TOKEN: process.env.E2E_TOKEN,
    },
  },
})
