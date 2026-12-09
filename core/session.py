"""
session.py - the life of ONE client connection, from connect to disconnect.

    router.py  = what happens to ONE message after the user is logged in
    session.py = everything around it: log in, sync, go live, clean up on disconnect

States
------
    awaiting_login --(login ok)--> active --(disconnect / too many bad logins)--> closed

How Person 2's protocol handlers use it (same 5 lines for every protocol):

    session = Session(connection)             # connection implements core.connection.Connection
    try:
        async for payload in decoded_messages:    # their code turns raw data into dicts
            await session.handle_incoming(payload)
    finally:
        await session.close()                 # runs on clean close, crash, or dropped Wi-Fi

handle_incoming never raises, so one bad message can't kill the connection loop.

Messages the CLIENT sends (all dicts with a "type" field)
---------------------------------------------------------
    {"type": "register", "username": ..., "password": ...}
    {"type": "login", "username": ..., "password": ..., "last_seen_seq": 0}
    {"type": "send_message", "client_msg_id": ..., "recipient_id" | "group_id": ..., "message_text": ...}

Messages the SERVER sends back
------------------------------
    {"type": "register_ok", "user_id": ...}           / {"type": "register_error", "error": ...}
    {"type": "login_ok", "user_id": ..., "username": ...}   / {"type": "login_error", "error": ...}
    {"type": "new_message", ...}                      (replayed history and live messages)
    {"type": "sync_complete", "last_seq": N}          (history replay finished; N = newest seq sent)
    {"type": "message_ack", ...}                      (from router.py)
    {"type": "error", "error": ...}
"""

import sys
from pathlib import Path

# Put the project root on the path BEFORE importing project modules.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import logging

import DB.database as database
from core import auth, registry
from core.router import route_message
from core.sync import sync_user

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# Settings
# --------------------------------------------------------------------------
MAX_LOGIN_ATTEMPTS = 5      # wrong passwords allowed on one connection before it is closed

USERNAME_MIN_LENGTH = 3     # matches CK_Users_UsernameLength in the schema
USERNAME_MAX_LENGTH = 20    # matches NVARCHAR(20) in the schema
PASSWORD_MIN_LENGTH = 6
PASSWORD_MAX_LENGTH = 128   # stops absurdly long passwords from burning CPU in PBKDF2

# Session states
AWAITING_LOGIN = "awaiting_login"
ACTIVE = "active"
CLOSED = "closed"


def _validate_credentials(username, password):
    """Return an error string if the username/password are not acceptable, else None."""

    if not isinstance(username, str) or not isinstance(password, str):
        return "Username and password are required."

    if not (USERNAME_MIN_LENGTH <= len(username) <= USERNAME_MAX_LENGTH):
        return (
            f"Username must be between {USERNAME_MIN_LENGTH} "
            f"and {USERNAME_MAX_LENGTH} characters."
        )

    if any(character.isspace() for character in username):
        return "Username cannot contain spaces."

    if not (PASSWORD_MIN_LENGTH <= len(password) <= PASSWORD_MAX_LENGTH):
        return (
            f"Password must be between {PASSWORD_MIN_LENGTH} "
            f"and {PASSWORD_MAX_LENGTH} characters."
        )

    return None


class Session:
    """State and behaviour for one connected client."""

    def __init__(self, connection):
        self.connection = connection
        self.user_id = None
        self.username = None

        self._state = AWAITING_LOGIN
        self._registered = False       # is this connection in the registry right now?
        self._failed_logins = 0

    # ----------------------------------------------------------------------
    # Public API (what Person 2 calls)
    # ----------------------------------------------------------------------
    @property
    def is_authenticated(self):
        return self._state == ACTIVE

    async def handle_incoming(self, payload):
        """Process one decoded message from the client. Never raises."""

        if self._state == CLOSED:
            return

        try:
            await self._dispatch(payload)

        except Exception:
            # Last line of defence: log it, tell the client, keep the loop alive.
            logger.exception("Unexpected error handling a message (user %s)", self.user_id)
            await self._send({"type": "error", "error": "Server error, please try again."})

    async def close(self):
        """Clean up after a disconnect. Safe to call more than once."""

        if self._state == CLOSED:
            return

        self._state = CLOSED

        # Remove from the registry so nobody tries to deliver to a dead connection.
        if self._registered:
            registry.remove_connection(self.user_id, self.connection)
            self._registered = False

        # Best effort: make sure the socket is shut. It may already be closed.
        try:
            await self.connection.close()
        except Exception:
            pass

    # ----------------------------------------------------------------------
    # Internals
    # ----------------------------------------------------------------------
    async def _send(self, data):
        """Send a dict to this client. Returns True on success. Never raises."""

        try:
            if not self.connection.is_connected:
                return False

            await self.connection.send(data)
            return True

        except Exception:
            return False

    async def _dispatch(self, payload):
        if not isinstance(payload, dict):
            await self._send({"type": "error", "error": "Invalid message format."})
            return

        message_type = payload.get("type")

        # ---- Before login: only register / login are allowed ----
        if self._state == AWAITING_LOGIN:
            if message_type == "register":
                await self._handle_register(payload)
            elif message_type == "login":
                await self._handle_login(payload)
            else:
                await self._send({"type": "error", "error": "Please log in first."})
            return

        # ---- After login ----
        if message_type == "send_message":
            await route_message(self.user_id, self.connection, payload)

        elif message_type in ("login", "register"):
            await self._send({"type": "error", "error": "You are already logged in."})

        else:
            # Group actions (create group, add member) would be added here.
            await self._send({"type": "error", "error": "Unknown message type."})

    async def _handle_register(self, payload):
        username = payload.get("username")
        password = payload.get("password")

        problem = _validate_credentials(username, password)
        if problem:
            await self._send({"type": "register_error", "error": problem})
            return

        try:
            user_id = await auth.register_user_async(username, password)

        except database.UsernameTaken:
            await self._send({"type": "register_error", "error": "That username is already taken."})
            return

        except database.StorageError:
            logger.exception("Registration failed for username %r", username)
            await self._send({"type": "register_error", "error": "Server error, please try again."})
            return

        # The client now sends a "login" message to sign in.
        await self._send({"type": "register_ok", "user_id": user_id})

    async def _handle_login(self, payload):
        username = payload.get("username")
        password = payload.get("password")
        last_seen_seq = payload.get("last_seen_seq", 0)

        if not isinstance(username, str) or not isinstance(password, str):
            await self._send({"type": "login_error", "error": "Username and password are required."})
            return

        # last_seen_seq: "the newest message this device already has" (0 = new device).
        if (
            isinstance(last_seen_seq, bool)
            or not isinstance(last_seen_seq, int)
            or last_seen_seq < 0
        ):
            await self._send({"type": "login_error", "error": "Invalid last_seen_seq."})
            return

        try:
            user = await auth.login_user_async(username, password)

        except database.StorageError:
            logger.exception("Login lookup failed for username %r", username)
            await self._send({"type": "login_error", "error": "Server error, please try again."})
            return

        if user is None:
            self._failed_logins += 1
            await self._send({"type": "login_error", "error": "Invalid username or password."})

            # Basic brute-force guard: too many wrong passwords on one connection.
            if self._failed_logins >= MAX_LOGIN_ATTEMPTS:
                await self.close()
            return

        # Authenticated.
        self.user_id = user["user_id"]
        self.username = user["username"]
        self._state = ACTIVE

        await self._send({
            "type": "login_ok",
            "user_id": self.user_id,
            "username": self.username
        })

        await self._go_live(last_seen_seq)

    async def _go_live(self, last_seen_seq):
        """Replay missed messages, then start receiving live ones, with no gap.

        Order matters:
          1. Sync once            - bulk replay of everything missed (can be slow).
          2. Register             - from now on, new messages are pushed live.
          3. Sync again           - catches anything stored between steps 1 and 2.
        If we registered first, a live message could overtake older history.
        If we never synced again, a message stored during step 1 could be missed.
        The client ignores any seq it already has, so an overlap is harmless.
        """

        last_seq = await sync_user(self.user_id, last_seen_seq, self.connection)

        if not self.connection.is_connected:
            return      # client left during replay; the handler's finally calls close()

        registry.add_connection(self.user_id, self.connection)
        self._registered = True

        last_seq = await sync_user(self.user_id, last_seq, self.connection)

        await self._send({"type": "sync_complete", "last_seq": last_seq})