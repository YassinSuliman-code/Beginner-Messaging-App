# Interface should be implemented by P2
from abc import ABC, abstractmethod


class Connection(ABC):
    """Base interface that all connection types must implement."""

    def __init__(self, user_id, protocol):
        self._user_id = user_id
        self._protocol = protocol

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
    async def send(self, data):
        """Send data through this connection."""
        pass

    @abstractmethod
    async def close(self):
        """Close this connection."""
        pass
