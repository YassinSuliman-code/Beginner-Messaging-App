"""
dashboard.py - adds the /metrics (JSON) and /dashboard (live page) routes. (Person 4)

Whoever writes the server's entry point adds ONE line after creating the aiohttp app:
    from core import dashboard
    dashboard.register_routes(app)
"""
from aiohttp import web

from core import stats

PAGE = """<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Server metrics</title>
<style>body{font-family:monospace;padding:12px}pre{white-space:pre-wrap}</style></head>
<body><h2>Server metrics (refreshes every second)</h2><pre id="out">loading...</pre>
<script>
async function tick() {
  const out = document.getElementById('out');
  try {
    const response = await fetch('/metrics');
    out.textContent = JSON.stringify(await response.json(), null, 2);
  } catch (error) {
    out.textContent = 'server unreachable';
  }
}
tick();
setInterval(tick, 1000);
</script></body></html>"""


async def _metrics(request):
    return web.json_response(stats.snapshot())


async def _dashboard(request):
    return web.Response(text=PAGE, content_type="text/html")


def register_routes(app):
    """Attach the metrics routes to an aiohttp application."""
    app.router.add_get("/metrics", _metrics)
    app.router.add_get("/dashboard", _dashboard)