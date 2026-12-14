"""
server.py
Main entry point for the messaging application.
Run from project root: python server.py
"""

import asyncio
import logging
from pathlib import Path
from aiohttp import web

from core import dashboard
from core.heartbeat import heartbeat_monitor
from DB import database
from protocols.sse import sse_events_handler, sse_send_handler
from protocols.websocket import websocket_handler
from protocols.tcp import tcp_client_handler

from protocols.tcp import (
    tcp_client_handler,
    close_tcp_connections
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)

HOST = "0.0.0.0"
PORT = 8000
CLIENT_DIR = Path(__file__).resolve().parent / "client"

TCP_HOST = HOST
TCP_PORT = 8765
MAX_TCP_FRAME_BYTES = 64 * 1024


async def health_check(request: web.Request):
    """Check whether the application server is running."""
    return web.json_response({
        "status": "running",
        "server": "Beginner Messaging App",
    })



async def client_index(request: web.Request):
    """Open the messaging UI from the server root URL."""
    raise web.HTTPFound("/client/index.html")

async def on_startup(app: web.Application):
    """Start background tasks and the TCP listener."""

    # Start raw TCP listener.
    app["tcp_server"] = await asyncio.start_server(
        tcp_client_handler,
        host=TCP_HOST,
        port=TCP_PORT,
        limit=MAX_TCP_FRAME_BYTES
    )

    # Start heartbeat monitor.
    app["heartbeat_task"] = asyncio.create_task(
        heartbeat_monitor()
    )

    logging.info(
        "TCP server listening on %s:%s",
        TCP_HOST,
        TCP_PORT
    )





async def on_cleanup(app: web.Application):
    """Stop TCP listener, heartbeat and database connections."""

    # 1. Stop accepting new TCP connections.
    tcp_server = app.get("tcp_server")

    if tcp_server is not None:
        tcp_server.close()
        await tcp_server.wait_closed()

    # 2. Close existing TCP client connections.
    await close_tcp_connections()

    # 3. Stop heartbeat monitor.
    heartbeat_task = app.get("heartbeat_task")

    if heartbeat_task is not None:
        heartbeat_task.cancel()

        try:
            await heartbeat_task
        except asyncio.CancelledError:
            pass

    # 4. Close database connection.
    await asyncio.to_thread(database.close)

    logging.info("Messaging server shut down successfully.")




def create_app() -> web.Application:
    """Create and configure the aiohttp application."""
    app = web.Application()

    app.router.add_get("/health", health_check)
    app.router.add_get("/", client_index)
    dashboard.register_routes(app)

    app.router.add_get("/ws", websocket_handler)
    app.router.add_get("/events", sse_events_handler)
    app.router.add_post("/send", sse_send_handler)

    if CLIENT_DIR.is_dir():
        app.router.add_static("/client/", path=str(CLIENT_DIR), name="client")

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    return app


if __name__ == "__main__":
    print(f"Starting messaging server on http://{HOST}:{PORT}")
    web.run_app(
        create_app(),
        host=HOST,
        port=PORT,
    )
