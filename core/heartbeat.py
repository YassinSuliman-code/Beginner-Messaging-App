"""
heartbeat.py - removes dead connections.

A phone that loses Wi-Fi usually never closes its socket cleanly, so the server would
keep it in the registry for minutes. This task checks every few seconds and closes any
connection we haven't heard from recently.

Start it ONCE when the server starts (Person 2's startup code):

    heartbeat_task = asyncio.create_task(heartbeat_monitor())

"Heard from" means connection.touch() was called. Session.handle_incoming does that for
every client message, and the protocol handlers should also call it on protocol-level
ping/pong frames. Clients should send {"type": "ping"} about every CLIENT_PING_INTERVAL
seconds, so a quiet but healthy client is not timed out.
"""

import asyncio
import logging
import time

from core import registry

logger = logging.getLogger(__name__)

CLIENT_PING_INTERVAL = 30   # clients send a ping this often (documentation for Person 3)
CONNECTION_TIMEOUT = 90     # silence longer than this = dead
CHECK_INTERVAL = 10         # how often the monitor looks


async def close_stale_connections(timeout=CONNECTION_TIMEOUT):
    """Close and unregister every connection that is dead or silent for too long.

    Returns how many were removed (handy for logging and tests).
    """
    now = time.monotonic()
    removed = 0

    # get_all_connections() returns a snapshot, so removing while looping is safe.
    for connection in registry.get_all_connections():
        if connection.is_connected and now - connection.last_seen <= timeout:
            continue

        try:
            await connection.close()
        except Exception:
            logger.exception("Error while closing a stale connection")

        registry.remove_connection(connection.user_id, connection)
        removed += 1

    return removed


async def heartbeat_monitor(interval=CHECK_INTERVAL, timeout=CONNECTION_TIMEOUT):
    """Run forever, closing stale connections every `interval` seconds."""
    while True:
        try:
            removed = await close_stale_connections(timeout)
            if removed:
                logger.info("Heartbeat removed %d stale connection(s)", removed)
        except Exception:
            logger.exception("Heartbeat check failed")

        await asyncio.sleep(interval)