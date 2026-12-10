
"""
server.py
Main entry point for the messaging application.
"""

import asyncio
from aiohttp import web

from core import dashboard
from DB import database

HOST = "127.0.0.1"
PORT = 8080


async def health_check(request):
    """Check whether the application server is running."""
    return web.json_response({
        "status": "running",
        "server": "Beginner Messaging App"
    })


async def cleanup(app):
    """Close database connections when the server shuts down."""
    await asyncio.to_thread(database.close)


def create_app():
    """Create and configure the aiohttp application."""

    app = web.Application()

    # Basic health endpoint
    app.router.add_get("/health", health_check)

    # Register dashboard and metrics endpoints
    dashboard.register_routes(app)

    # Cleanup when the application stops
    app.on_cleanup.append(cleanup)

    return app


if __name__ == "__main__":
    print(f"Starting messaging server on {HOST}:{PORT}")

    web.run_app(
        create_app(),
        host=HOST,
        port=PORT
    )
