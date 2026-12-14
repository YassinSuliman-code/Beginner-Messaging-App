
"""
tcp.py - Raw TCP transport for the messaging application.

Protocol:
    - UTF-8 encoded JSON
    - One JSON object per line
    - Every message must end with \\n

The TCP transport uses the same Session and Connection
interfaces as WebSocket and SSE.
"""

import asyncio
import json
import logging

from core.connection import Connection
from core.session import Session

logger = logging.getLogger(__name__)

MAX_FRAME_BYTES = 64 * 1024
LOGIN_TIMEOUT = 60
ACTIVE_TCP_CONNECTIONS = set()


class TcpConnection(Connection):
    """Connection implementation over a raw asyncio TCP socket."""

    def __init__(self, writer: asyncio.StreamWriter):
        super().__init__(user_id=None, protocol="tcp")
        self.writer = writer

    async def _send_now(self, data: dict):
        """Encode a dictionary as JSON and transmit it."""

        if self.writer.is_closing():
            raise ConnectionError("TCP connection is closed")

        encoded = (
            json.dumps(data, separators=(",", ":")) + "\n"
        ).encode("utf-8")

        self.writer.write(encoded)
        await self.writer.drain()

    async def _close_transport(self):
        """Close the TCP socket."""

        if not self.writer.is_closing():
            self.writer.close()

        try:
            await self.writer.wait_closed()
        except (ConnectionError, OSError):
            pass


async def tcp_client_handler(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter
):
    """Handle one incoming TCP client."""

    peer = writer.get_extra_info("peername")
    logger.info("TCP client connected: %s", peer)

    connection = TcpConnection(writer)
    connection.peer_ip = peer[0] if peer else None
    connection.start_writer()

    session = Session(connection)
    ACTIVE_TCP_CONNECTIONS.add(connection)

    try:
        while connection.is_connected:

            try:
                if session.is_authenticated:
                    line = await reader.readline()
                else:
                    line = await asyncio.wait_for(
                        reader.readline(),
                        timeout=LOGIN_TIMEOUT
                    )

            except (ValueError, asyncio.LimitOverrunError):
                logger.warning("TCP frame exceeded size limit: %s", peer)
                break

            except asyncio.TimeoutError:
                logger.info("TCP login timeout: %s", peer)
                break

            # Empty line means the client disconnected.
            if not line:
                break

            if len(line) > MAX_FRAME_BYTES:
                logger.warning("TCP frame too large: %s", peer)
                break

            try:
                payload = json.loads(line.decode("utf-8"))

            except (UnicodeDecodeError, json.JSONDecodeError):
                await connection.send({
                    "type": "error",
                    "error": "Invalid JSON message."
                })
                continue

            # Authentication, routing and synchronization
            # are handled by the shared Session.
            await session.handle_incoming(payload)

    except asyncio.CancelledError:
        raise

    except (ConnectionError, OSError):
        logger.info("TCP client disconnected unexpectedly: %s", peer)

    except Exception:
        logger.exception("Unexpected TCP handler error: %s", peer)

    finally:
        await session.close()
        ACTIVE_TCP_CONNECTIONS.discard(connection)
        logger.info("TCP client disconnected: %s", peer)



async def close_tcp_connections():
    """Close all currently connected TCP clients."""

    connections = list(ACTIVE_TCP_CONNECTIONS)

    if connections:
        await asyncio.gather(
            *(connection.close() for connection in connections),
            return_exceptions=True
        )
