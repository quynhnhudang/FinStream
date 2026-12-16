// Build-time configuration (Vite inlines import.meta.env.VITE_* at build).
//
// VITE_WS_TOKEN is the ml_service shared token (WS_AUTH_TOKEN). Anything
// built into a browser bundle is readable by whoever loads the page, so it
// is a gate against random clients, not a secret per user (README
// "Security").
export const WS_URL = import.meta.env.VITE_WS_URL || 'ws://localhost:8765'
export const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8080'
export const TOKEN = import.meta.env.VITE_WS_TOKEN || ''

export function wsUrl(base = WS_URL, token = TOKEN) {
  if (!token) return base
  return `${base}${base.includes('?') ? '&' : '?'}token=${encodeURIComponent(token)}`
}

export function apiHeaders(token = TOKEN) {
  return token ? { Authorization: `Bearer ${token}` } : {}
}
