import asyncio
import json
import logging
import uuid
from aiohttp import web

from core.connection import Connection
from core.session import Session

logger = logging.getLogger(__name__)

_sse_sessions: dict[str, dict] = {}

KEEPALIVE_INTERVAL = 20.0   # seconds between ": keepalive" comments
DISCONNECT_POLL = 1.0       # how often we check whether the client has gone


class SseConnection(Connection):
    """Connection implementation that writes outbound JSON dicts as SSE events."""

    def __init__(self, response: web.StreamResponse, user_id=None):
        super().__init__(user_id=user_id, protocol="sse")
        self.response = response
        self._closed_event = asyncio.Event()

    async def _send_now(self, data: dict):
        if self._closed_event.is_set():
            raise ConnectionError("SSE stream closed")
        event_name = data.get("type", "message") if isinstance(data, dict) else "message"
        frame = f"event: {event_name}\ndata: {json.dumps(data)}\n\n".encode("utf-8")
        await self.response.write(frame)

    async def _close_transport(self):
        self._closed_event.set()

    async def wait_until_closed(self):
        await self._closed_event.wait()


async def sse_events_handler(request: web.Request) -> web.StreamResponse:
    """aiohttp route handler for GET /events (Server-Sent Events stream)."""
    response = web.StreamResponse(
        status=200,
        reason="OK",
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
    await response.prepare(request)

    session_id = uuid.uuid4().hex
    conn = SseConnection(response=response, user_id=None)
    conn.peer_ip = request.remote
    conn.start_writer()
    session = Session(conn)

    _sse_sessions[session_id] = {"session": session, "conn": conn}

    try:
        open_payload = {"type": "stream_open", "session_id": session_id}
        await response.write(f"event: stream_open\ndata: {json.dumps(open_payload)}\n\n".encode("utf-8"))

        since_keepalive = 0.0
        while conn.is_connected:
            try:
                await asyncio.wait_for(conn.wait_until_closed(), timeout=DISCONNECT_POLL)
                break
            except asyncio.TimeoutError:
                pass

            # Notice a closed socket right away instead of waiting for the next keepalive
            # write to fail, so the dashboard count drops within about a second.
            transport = request.transport
            if transport is None or transport.is_closing():
                break

            since_keepalive += DISCONNECT_POLL
            if since_keepalive >= KEEPALIVE_INTERVAL:
                since_keepalive = 0.0
                try:
                    await response.write(b": keepalive\n\n")
                except Exception:
                    break
    except (asyncio.CancelledError, ConnectionResetError, OSError):
        pass
    except Exception:
        logger.exception("SSE stream error for session %s", session_id)
    finally:
        _sse_sessions.pop(session_id, None)
        await session.close()

    return response


async def sse_send_handler(request: web.Request) -> web.Response:
    """aiohttp route handler for POST /send."""
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON body."}, status=400)

    if not isinstance(body, dict):
        return web.json_response({"ok": False, "error": "JSON body must be an object."}, status=400)

    session_id = body.get("session_id")
    if not session_id or session_id not in _sse_sessions:
        return web.json_response({"ok": False, "error": "Invalid or expired session_id."}, status=404)

    entry = _sse_sessions[session_id]
    session: Session = entry["session"]
    conn: SseConnection = entry["conn"]

    if not conn.is_connected:
        _sse_sessions.pop(session_id, None)
        return web.json_response({"ok": False, "error": "SSE stream is closed."}, status=410)

    if "payload" in body and isinstance(body["payload"], dict):
        payload = body["payload"]
    else:
        payload = {k: v for k, v in body.items() if k != "session_id"}

    conn.touch()
    await session.handle_incoming(payload)
    return web.json_response({"ok": True})
