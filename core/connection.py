import asyncio
import json
import time
from abc import ABC, abstractmethod

from core import stats

OUTGOING_QUEUE_SIZE = 100       # max messages waiting to be sent to ONE client
SEND_WAIT_TIMEOUT = 15          # seconds send_wait() will wait for room in a full queue


class Connection(ABC):

    def __init__(self, user_id, protocol):
        self.user_id = user_id
        self.protocol = protocol
        self.peer_ip = None             # set by the protocol handler; used for login rate limiting

        self.is_connected = True
        self.last_seen = time.monotonic()   # updated by touch(); read by the heartbeat monitor

        self.outgoing_queue = asyncio.Queue(maxsize=OUTGOING_QUEUE_SIZE)
        self.writer_task = None

    # ------------------------------------------------------------------
    # To be provided by each protocol (Person 2)
    # ------------------------------------------------------------------
    @abstractmethod
    async def _send_now(self, data):
        """Encode `data` (a dict) and transmit it through the real transport."""

    async def _close_transport(self):
        """Close the real socket. Override in subclasses; the default does nothing."""

    # ------------------------------------------------------------------
    # Liveness
    # ------------------------------------------------------------------
    def touch(self):
        """Record that we just heard from this client (any message, ping or pong)."""
        self.last_seen = time.monotonic()

    # ------------------------------------------------------------------
    # Sending
    # ------------------------------------------------------------------
    def start_writer(self):
        """Start the background task that drains the queue. Safe to call repeatedly."""
        if self.writer_task is None and self.is_connected:
            self.writer_task = asyncio.create_task(self._writer())

    async def send(self, data):
        """Queue a message without waiting. Use this for LIVE messages.

        Returns True if queued, False if the connection is closed or the client is
        too far behind (queue full). In the full case the connection is closed:
        the client reconnects and catches up from its last-seen seq, so nothing is lost.
        """
        if not self.is_connected:
            return False

        self.start_writer()

        try:
            self.outgoing_queue.put_nowait(data)
            return True

        except asyncio.QueueFull:
            # METRICS (Person 4): a client was too slow and is being dropped.
            stats.count("slow_clients_dropped", self.protocol)
            await self.close()
            return False

    async def send_wait(self, data):
        """Queue a message, WAITING for room if the queue is full. Use this for history replay.

        Replay can be hundreds of messages. send() would overflow the queue and drop the
        client, so replay waits for the writer to catch up instead. Returns False if the
        connection closed, or the client stayed stuck for SEND_WAIT_TIMEOUT seconds.
        """
        if not self.is_connected:
            return False

        self.start_writer()

        try:
            await asyncio.wait_for(
                self.outgoing_queue.put(data),
                timeout=SEND_WAIT_TIMEOUT
            )
            return self.is_connected

        except asyncio.TimeoutError:
            await self.close()
            return False

    async def _writer(self):
        """Background task: send queued messages one by one, in order."""
        try:
            while self.is_connected:
                data = await self.outgoing_queue.get()

                try:
                    await self._send_now(data)

                    # METRICS (Person 4): count what was really sent. The size is
                    # the JSON size of the message (an estimate of the bytes sent).
                    stats.count("messages_sent", self.protocol)
                    try:
                      stats.count("bytes_out", self.protocol, len(json.dumps(data).encode("utf-8")))
                    except (TypeError, ValueError):
                        pass
                finally:
                    self.outgoing_queue.task_done()

        except asyncio.CancelledError:
            raise

        except Exception:
            # The transport failed (client gone). Shut this connection down.
            await self.close()

    # ------------------------------------------------------------------
    # Closing
    # ------------------------------------------------------------------
    async def close(self):
        """Close this connection. Safe to call more than once."""
        if not self.is_connected:
            return

        self.is_connected = False

        # Throw away unsent messages; this also wakes any send_wait() blocked on a full queue.
        while not self.outgoing_queue.empty():
            try:
                self.outgoing_queue.get_nowait()
                self.outgoing_queue.task_done()
            except (asyncio.QueueEmpty, ValueError):
                break

        # Stop the writer (unless close() was called from inside the writer itself).
        if self.writer_task is not None and self.writer_task is not asyncio.current_task():
            self.writer_task.cancel()

        try:
            await self._close_transport()
        except Exception:
            pass