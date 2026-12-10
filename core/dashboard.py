"""
dashboard.py - adds /metrics (JSON), /dashboard (live page) and /nettest (phone
round-trip test for both protocols). (Person 4)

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


# Opened on a phone: times 50 ping -> pong round trips over each protocol.
NETTEST = """<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Network test</title>
<style>body{font-family:monospace;padding:12px}button{font-size:20px;padding:12px}pre{white-space:pre-wrap}</style></head>
<body><h2>Round-trip test (50 pings each)</h2><button id="go">Start</button><pre id="out"></pre>
<script>
const out = document.getElementById('out');
const N = 50;
let pong = () => {};                       // resolves the ping we are waiting for
const nextPong = () => new Promise(done => pong = done);

async function measure(name, send) {
  const times = [];
  for (let i = 0; i < N; i++) {
    const reply = nextPong(), start = performance.now();
    send();
    await reply;
    times.push(performance.now() - start);
  }
  times.sort((a, b) => a - b);
  const avg = times.reduce((a, b) => a + b) / N;
  out.textContent += name + ': avg ' + avg.toFixed(1) + ' ms, p95 ' +
    times[Math.floor(0.95 * (N - 1))].toFixed(1) + ' ms\\n';
}

document.getElementById('go').onclick = async () => {
  out.textContent = '';
  const ws = new WebSocket('ws://' + location.host + '/ws');
  ws.onmessage = e => { if (JSON.parse(e.data).type === 'pong') pong(); };
  await new Promise(done => ws.onopen = done);
  await measure('WebSocket', () => ws.send('{"type":"ping"}'));
  ws.close();

  const stream = new EventSource('/events');
  stream.addEventListener('pong', () => pong());
  const id = await new Promise(done => stream.addEventListener('stream_open',
    e => done(JSON.parse(e.data).session_id)));
  await measure('HTTP + SSE', () => fetch('/send', {method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({session_id: id, type: 'ping'})}));
  stream.close();
};
</script></body></html>"""


async def _nettest(request):
    return web.Response(text=NETTEST, content_type="text/html")


async def _metrics(request):
    return web.json_response(stats.snapshot())


async def _dashboard(request):
    return web.Response(text=PAGE, content_type="text/html")


def register_routes(app):
    """Attach the metrics routes to an aiohttp application."""
    app.router.add_get("/metrics", _metrics)
    app.router.add_get("/dashboard", _dashboard)
    app.router.add_get("/nettest", _nettest)