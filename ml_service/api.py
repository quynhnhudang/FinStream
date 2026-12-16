"""
HTTP side of ml_service (aiohttp, HTTP_PORT, default 8080):

  GET /api/anomalies   historical anomalies from Postgres, newest first.
                       Filters: symbol (comma list), since, until (ISO-8601 or
                       epoch ms), min_mse, trader; limit (1..500, default 100);
                       cursor (from the previous page's next_cursor).
                       -> {"items": [...], "next_cursor": str | null}
  GET /healthz         200 while the stream consumer loop is alive
  GET /metrics         Prometheus text format

/api/* needs the shared token when WS_AUTH_TOKEN is set ("Authorization:
Bearer <token>" or ?token=). Browser access is limited to ALLOWED_ORIGINS
via CORS. /healthz and /metrics are unauthenticated: they are meant for the
container network (healthchecks, Prometheus), not for publishing.
"""
import hmac
import json
import time

from aiohttp import web
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

import db


def token_ok(expected, presented):
    """Constant-time token check; no token configured = open."""
    if not expected:
        return True
    return presented is not None and hmac.compare_digest(expected.encode(), presented.encode())


def make_app(state):
    """state: object with .token, .allowed_origins (set), .writer (AnomalyWriter
    or None), .last_poll (monotonic seconds of the consumer's last poll)."""

    @web.middleware
    async def cors_and_auth(request, handler):
        origin = request.headers.get("Origin")
        cors = {}
        if origin and origin in state.allowed_origins:
            cors = {"Access-Control-Allow-Origin": origin, "Vary": "Origin",
                    "Access-Control-Allow-Headers": "Authorization",
                    "Access-Control-Allow-Methods": "GET, OPTIONS"}
        if request.method == "OPTIONS":
            return web.Response(status=204, headers=cors)
        if request.path.startswith("/api/"):
            auth = request.headers.get("Authorization", "")
            presented = auth[7:] if auth.startswith("Bearer ") else request.query.get("token")
            if not token_ok(state.token, presented):
                return web.json_response({"error": "unauthorized"}, status=401, headers=cors)
        resp = await handler(request)
        resp.headers.update(cors)
        return resp

    async def anomalies(request):
        pool = state.writer.pool if state.writer else None
        if pool is None:
            return web.json_response({"error": "database unavailable"}, status=503)
        params = {k: v for k, v in request.query.items() if k != "token"}
        try:
            body = await db.query_anomalies(pool, params)
        except ValueError as e:
            return web.json_response({"error": str(e)}, status=400)
        return web.json_response(body, dumps=json.dumps)

    async def healthz(_request):
        age = time.monotonic() - state.last_poll
        ok = age < 15
        return web.json_response({"ok": ok, "last_poll_age_s": round(age, 1),
                                  "db_connected": bool(state.writer and state.writer.pool)},
                                 status=200 if ok else 503)

    async def prom(_request):
        return web.Response(body=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    app = web.Application(middlewares=[cors_and_auth])
    app.router.add_get("/api/anomalies", anomalies)
    app.router.add_get("/healthz", healthz)
    app.router.add_get("/metrics", prom)
    return app
