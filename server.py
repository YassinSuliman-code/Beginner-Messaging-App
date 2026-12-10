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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)

HOST = "0.0.0.0"
PORT = 8000
CLIENT_DIR = Path(__file__).resolve().parent / "client"


async def health_check(request: web.Request):
    """Check whether the application server is running."""
    return web.json_response({
        "status": "running",
        "server": "Beginner Messaging App",
    })


async def on_startup(app: web.Application):
    """Start background tasks once when the server starts."""
    app["heartbeat_task"] = asyncio.create_task(heartbeat_monitor())


async def on_cleanup(app: web.Application):
    """Stop background tasks and close database connections on shutdown."""
    heartbeat_task = app.get("heartbeat_task")
    if heartbeat_task is not None:
        heartbeat_task.cancel()
        try:
            await heartbeat_task
        except asyncio.CancelledError:
            pass

    await asyncio.to_thread(database.close)


def create_app() -> web.Application:
    """Create and configure the aiohttp application."""
    app = web.Application()

    app.router.add_get("/health", health_check)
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
