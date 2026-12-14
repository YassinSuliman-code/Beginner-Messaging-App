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
    {"type": "create_group", "group_name": ...}
    {"type": "add_group_member", "group_id": ..., "user_id": ...}      (group creator only)
    {"type": "ping"}                                  (send about every 30 s so we know you are alive)

Messages the SERVER sends back
------------------------------
    {"type": "register_ok", "user_id": ...}           / {"type": "register_error", "error": ...}
    {"type": "login_ok", "user_id": ..., "username": ...}   / {"type": "login_error", "error": ...}
    {"type": "new_message", ...}                      (replayed history and live messages)
    {"type": "sync_complete", "last_seq": N}          (history replay finished; N = newest seq sent)
    {"type": "message_ack", ...}                      (from router.py)
    {"type": "group_created", "group_id": ..., "group_name": ...}
    {"type": "member_added", "group_id": ..., "user_id": ..., "added": true | false}
    {"type": "pong"}
    {"type": "error", "error": ...}
"""

import sys
from pathlib import Path

# Put the project root on the path BEFORE importing project modules.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import asyncio
import json
import logging
import time

import DB.database as database
from core import auth, groups, registry, stats
from core.router import route_message
from core.sync import sync_user

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# Settings
# --------------------------------------------------------------------------
MAX_LOGIN_ATTEMPTS = 5      # wrong passwords allowed on one connection before it is closed
LOGIN_DEADLINE = 30         # seconds a new connection may stay logged out before it is closed

# Failed-login limits across ALL connections (opening a new connection does not reset them).
LOGIN_FAIL_WINDOW = 60      # seconds that a failed attempt counts for
MAX_FAILS_PER_USERNAME = 10
MAX_FAILS_PER_IP = 30

# Session states
AWAITING_LOGIN = "awaiting_login"
ACTIVE = "active"
CLOSED = "closed"

# Username/password rules live in auth.py (validate_credentials): one place only.

_failed_logins_by_key = {}  # ("user", name) / ("ip", address) -> list of time.monotonic() stamps


def _recent_failures(key):
    """Failures for `key` inside the window. Drops old stamps (and empty keys)."""
    cutoff = time.monotonic() - LOGIN_FAIL_WINDOW
    stamps = [t for t in _failed_logins_by_key.get(key, ()) if t > cutoff]
    if stamps:
        _failed_logins_by_key[key] = stamps
    else:
        _failed_logins_by_key.pop(key, None)
    return len(stamps)


def _record_failure(key):
    _failed_logins_by_key.setdefault(key, []).append(time.monotonic())
    if len(_failed_logins_by_key) > 10000:      # keep memory bounded under a spray attack
        for k in list(_failed_logins_by_key):
            _recent_failures(k)


class Session:
    """State and behaviour for one connected client."""

    def __init__(self, connection):
        self.connection = connection
        self.user_id = None
        self.username = None

        self._state = AWAITING_LOGIN
        self._registered = False       # is this connection in the registry right now?
        self._failed_logins = 0

        # A connection that never logs in is not in the registry, so the heartbeat monitor
        # cannot see it. This deadline closes it instead.
        self._login_deadline_task = None
        try:
            self._login_deadline_task = asyncio.get_running_loop().create_task(self._login_deadline())
        except RuntimeError:           # no running loop (for example a unit test): skip the deadline
            pass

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

        # We just heard from this client: keeps the heartbeat monitor from timing it out.
        self.connection.touch()

        # METRICS (Person 4): one decoded message arrived from this protocol.
        stats.count("frames_in", self.connection.protocol)
                # METRICS (Person 4): size of the incoming message, re-encoded as JSON (an estimate).
        try:
            stats.count("bytes_in", self.connection.protocol,
                        len(json.dumps(payload).encode("utf-8")))
        except (TypeError, ValueError):
            pass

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
        self._cancel_login_deadline()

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
    async def _login_deadline(self):
        await asyncio.sleep(LOGIN_DEADLINE)
        if self._state == AWAITING_LOGIN:
            stats.count("login_timeouts", self.connection.protocol)
            logger.info("Closing a connection that did not log in within %ss", LOGIN_DEADLINE)
            await self.close()

    def _cancel_login_deadline(self):
        task = self._login_deadline_task
        self._login_deadline_task = None
        if task is not None and task is not asyncio.current_task():
            task.cancel()

    def _login_keys(self, username):
        keys = [("user", username.strip().lower())]
        peer_ip = getattr(self.connection, "peer_ip", None)
        if peer_ip:
            keys.append(("ip", peer_ip))
        return keys

    def _login_blocked(self, username):
        for kind, value in self._login_keys(username):
            limit = MAX_FAILS_PER_USERNAME if kind == "user" else MAX_FAILS_PER_IP
            if _recent_failures((kind, value)) >= limit:
                return True
        return False

    async def _send(self, data):
        """Send a dict to this client. Returns True on success. Never raises."""

        try:
            if not self.connection.is_connected:
                return False

            # send() returns False (instead of raising) if the client is gone or too far behind.
            result = await self.connection.send(data)
            return result is not False

        except Exception:
            return False

    async def _dispatch(self, payload):
        if not isinstance(payload, dict):
            await self._send({"type": "error", "error": "Invalid message format."})
            return

        message_type = payload.get("type")

        # ---- Heartbeat: allowed in any state ----
        if message_type == "ping":
            await self._send({"type": "pong"})
            return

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

        elif message_type == "create_group":
            await self._handle_create_group(payload)

        elif message_type == "add_group_member":
            await self._handle_add_group_member(payload)

        elif message_type in ("login", "register"):
            await self._send({"type": "error", "error": "You are already logged in."})

        else:
            await self._send({"type": "error", "error": "Unknown message type."})

    async def _handle_create_group(self, payload):
        try:
            group = await asyncio.to_thread(
                groups.create_group_for_user,
                self.user_id,
                payload.get("group_name")
            )

        except groups.GroupError as error:
            await self._send({"type": "error", "error": str(error)})
            return

        except database.StorageError:
            logger.exception("Creating a group failed (user %s)", self.user_id)
            await self._send({"type": "error", "error": "Server error, please try again."})
            return

        await self._send({
            "type": "group_created",
            "group_id": group["group_id"],
            "group_name": group["group_name"]
        })

    async def _handle_add_group_member(self, payload):
        group_id = payload.get("group_id")
        new_user_id = payload.get("user_id")

        try:
            added = await asyncio.to_thread(
                groups.add_member_to_group,
                self.user_id,
                group_id,
                new_user_id
            )

        except groups.GroupError as error:
            await self._send({"type": "error", "error": str(error)})
            return

        except database.StorageError:
            logger.exception("Adding a group member failed (user %s)", self.user_id)
            await self._send({"type": "error", "error": "Server error, please try again."})
            return

        await self._send({
            "type": "member_added",
            "group_id": group_id,
            "user_id": new_user_id,
            "added": added      # False means they were already a member
        })

        await self._send_group_list(new_user_id)

    async def _send_rosters(self):
        """Send this user contacts and groups after login."""
        try:
            users, user_groups = await asyncio.gather(
                asyncio.to_thread(database.get_all_users),
                asyncio.to_thread(database.get_user_groups, self.user_id)
            )
        except database.StorageError:
            logger.exception("Could not load rosters for user %s", self.user_id)
            await self._send({
                "type": "error",
                "error": "Unable to load contacts and groups."
            })
            return

        await self._send({"type": "user_list", "users": users})
        await self._send({"type": "group_list", "groups": user_groups})

    async def _send_group_list(self, user_id):
        """Refresh group lists for the users active connections."""
        try:
            user_groups = await asyncio.to_thread(database.get_user_groups, user_id)
        except database.StorageError:
            logger.exception("Could not load groups for user %s", user_id)
            return

        event = {"type": "group_list", "groups": user_groups}
        for connection in registry.get_user_connections(user_id):
            try:
                await connection.send(event)
            except Exception:
                logger.exception("Could not send group list to user %s", user_id)

    async def _handle_register(self, payload):
        username = payload.get("username")
        password = payload.get("password")

        try:
            user_id = await auth.register_user_async(username, password)

        except auth.InvalidCredentials as error:
            # Bad username/password format; the message says what to fix.
            await self._send({"type": "register_error", "error": str(error)})
            return

        except database.UsernameTaken:
            await self._send({"type": "register_error", "error": "That username is already taken."})
            return

        except database.StorageError:
            logger.exception("Registration failed for username %r", username)
            await self._send({"type": "register_error", "error": "Server error, please try again."})
            return

        # METRICS (Person 4): a new account was created.
        stats.count("registrations")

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

        # Cheap check BEFORE the slow password hash, so guessing cannot also burn server CPU.
        if self._login_blocked(username):
            stats.count("logins_blocked", self.connection.protocol)
            await self._send({"type": "login_error", "error": "Too many failed attempts. Try again in a minute."})
            return

        try:
            # METRICS (Person 4): time the login (password hashing is slow on purpose).
            started = time.perf_counter()
            user = await auth.login_user_async(username, password)
            stats.observe("login_ms", (time.perf_counter() - started) * 1000)

        except database.StorageError:
            logger.exception("Login lookup failed for username %r", username)
            await self._send({"type": "login_error", "error": "Server error, please try again."})
            return

        if self._state != AWAITING_LOGIN:
            return      # closed, or already logged in, while the password check was running

        if user is None:
            stats.count("logins_failed")        # METRICS (Person 4)
            self._failed_logins += 1
            for key in self._login_keys(username):
                _record_failure(key)
            await self._send({"type": "login_error", "error": "Invalid username or password."})

            # Basic brute-force guard: too many wrong passwords on one connection.
            if self._failed_logins >= MAX_LOGIN_ATTEMPTS:
                await self.close()
            return

        # Authenticated.
        self.user_id = user["user_id"]
        self.username = user["username"]
        self._state = ACTIVE
        self._cancel_login_deadline()
        _failed_logins_by_key.pop(("user", username.strip().lower()), None)   # fresh start after success
        stats.count("logins_ok", self.connection.protocol)   # METRICS (Person 4)

        # The connection was created before we knew who it was. The heartbeat monitor
        # needs the right user_id on it to remove it from the registry later.
        self.connection.user_id = self.user_id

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

        # METRICS (Person 4): time the bulk replay (reconnect sync time).
        started = time.perf_counter()
        last_seq = await sync_user(self.user_id, last_seen_seq, self.connection)
        stats.observe("replay_ms", (time.perf_counter() - started) * 1000)

        if not self.connection.is_connected:
            return      # client left during replay; the handler's finally calls close()

        registry.add_connection(self.user_id, self.connection)
        self._registered = True

        last_seq = await sync_user(self.user_id, last_seq, self.connection)

        await self._send({"type": "sync_complete", "last_seq": last_seq})
        await self._send_rosters()
