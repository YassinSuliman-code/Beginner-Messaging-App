# Interface should be implemented by P2
from abc import ABC, abstractmethod

import asyncio
from abc import ABC, abstractmethod

import time

HEARTBEAT_INTERVAL = 30
CONNECTION_TIMEOUT = 90


class Connection(ABC):

    def __init__(self, user_id, protocol):
        self.user_id = user_id
        self.protocol = protocol

        self.outgoing_queue = asyncio.Queue(maxsize=100)
        self.writer_task = None

        self.is_connected = True

    @abstractmethod
    async def _send_now(self, data):
        """Actually transmit data through the transport."""
        pass

    async def send(self, data):
        if not self.is_connected:
            return False

        try:
            self.outgoing_queue.put_nowait(data)
            return True

        except asyncio.QueueFull:
            await self.close()
            return False

    async def _writer(self):
        try:
            while self.is_connected:
                data = await self.outgoing_queue.get()

                try:
                    await self._send_now(data)
                finally:
                    self.outgoing_queue.task_done()

        except Exception:
            await self.close()

    def start_writer(self):
        if self.writer_task is None:
            self.writer_task = asyncio.create_task(self._writer())

    @abstractmethod
    async def close(self):
        pass


    @property
    def user_id(self):
        """Return the ID of the user associated with this connection."""
        return self._user_id

    @property
    def protocol(self):
        """Return the connection protocol (e.g. websocket, tcp)."""
        return self._protocol

    @property
    @abstractmethod
    def is_connected(self):
        """Return True if the connection is currently active."""
        pass

    @abstractmethod
    async def close(self):
        """Close this connection."""
        pass


    async def heartbeat_monitor(registry):
        while True:
            now = time.monotonic()

            # Iterate over a snapshot of all connections
            for connection in registry.get_all_connections():

                if now - connection.last_seen > CONNECTION_TIMEOUT:
                    await connection.close()
                    registry.remove_connection(
                        connection.user_id,
                        connection
                    )

            await asyncio.sleep(10)
