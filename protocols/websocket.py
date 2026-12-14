import asyncio
import json
import logging
from aiohttp import WSMsgType, web

from core.connection import Connection
from core.session import Session

logger = logging.getLogger(__name__)


class WebSocketConnection(Connection):
    """Connection implementation over an aiohttp WebSocket using JSON frames."""

    def __init__(self, ws: web.WebSocketResponse, user_id=None):
        super().__init__(user_id=user_id, protocol="websocket")
        self.ws = ws

    async def _send_now(self, data: dict):
        if self.ws.closed:
            raise ConnectionError("WebSocket is closed")
        await self.ws.send_str(json.dumps(data))

    async def _close_transport(self):
        if not self.ws.closed:
            await self.ws.close()


async def websocket_handler(request: web.Request) -> web.WebSocketResponse:
    """aiohttp route handler for /ws."""
    ws = web.WebSocketResponse(heartbeat=None)
    await ws.prepare(request)

    conn = WebSocketConnection(ws=ws, user_id=None)
    conn.peer_ip = request.remote
    conn.start_writer()
    session = Session(conn)

    async def decoded_messages():
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                try:
                    yield json.loads(msg.data)
                except (json.JSONDecodeError, TypeError):
                    yield msg.data
            elif msg.type in (WSMsgType.PING, WSMsgType.PONG):
                conn.touch()
            elif msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.ERROR):
                break

    try:
        async for payload in decoded_messages():
            await session.handle_incoming(payload)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("WebSocket loop error")
    finally:
        await session.close()

    return ws
