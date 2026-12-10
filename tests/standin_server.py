"""
standin_server.py - TEST HARNESS (Person 4): the team's real server, with a FAKE database.

REAL: server.py, both protocols (WebSocket and HTTP+SSE), session, router, sync, auth.
FAKE: the database and group storage (kept in memory), so SQL Server is not needed.
Any result measured this way must say "in-memory database" in the report.

Run:  python tests/standin_server.py [port]        (default 8000)
"""
import os
import secrets
import sys
import threading
import time
import types
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# --------------------------------------------------------------------------
# 1. Fake database. Installed into sys.modules BEFORE any core module is imported,
#    so "import DB.database as database" in the team's code picks up this one.
# --------------------------------------------------------------------------
class StorageError(Exception):
    pass


class UsernameTaken(Exception):
    pass


_lock = threading.Lock()
_users = {}        # user_id -> {"user_id", "username", "password_hash", "salt"}
_by_name = {}      # username -> user_id
_messages = []     # every stored message; seq = index + 1
_dedup = {}        # (sender_id, client_msg_id) -> stored message
_groups = {}       # group_id -> {"name", "owner", "members": set()}
_DELAY = float(os.environ.get("FAKE_DB_DELAY_MS", "0")) / 1000


def _delay():
    if _DELAY:
        time.sleep(_DELAY)


def create_user(username, password_hash, salt):
    _delay()
    with _lock:
        if username in _by_name:
            raise UsernameTaken(username)
        user_id = secrets.token_hex(3).upper()          # 6 characters
        while user_id in _users:
            user_id = secrets.token_hex(3).upper()
        _users[user_id] = {"user_id": user_id, "username": username,
                           "password_hash": password_hash, "salt": salt}
        _by_name[username] = user_id
        return user_id


def get_user_by_username(username):
    _delay()
    with _lock:
        user_id = _by_name.get(username)
        return dict(_users[user_id]) if user_id else None


def get_user_by_id(user_id):
    _delay()
    with _lock:
        user = _users.get(user_id)
        return dict(user) if user else None


def is_group_member(group_id, user_id):
    _delay()
    with _lock:
        group = _groups.get(group_id)
        return bool(group and user_id in group["members"])


def get_group_members(group_id):
    _delay()
    with _lock:
        group = _groups.get(group_id)
        return list(group["members"]) if group else []


def store_message(client_msg_id, sender_id, recipient_id, group_id,
                  message_text, msg_type="text"):
    """Store a message once per (sender, client_msg_id); repeats are marked duplicate."""
    _delay()
    with _lock:
        key = (sender_id, str(client_msg_id))
        if key in _dedup:
            old = _dedup[key]
            return {"seq": old["seq"], "sent_at": old["sent_at"], "duplicate": True}
        message = {
            "seq": len(_messages) + 1,
            "client_msg_id": client_msg_id,
            "sender_id": sender_id,
            "recipient_id": recipient_id,
            "group_id": group_id,
            "message_text": message_text,
            "msg_type": msg_type,
            "sent_at": datetime.now(timezone.utc),
        }
        _messages.append(message)
        _dedup[key] = message
        return {"seq": message["seq"], "sent_at": message["sent_at"], "duplicate": False}


def get_messages_after(user_id, last_seq, limit=500):
    """Messages newer than last_seq that this user sent, received, or got via a group."""
    _delay()
    with _lock:
        my_groups = {gid for gid, g in _groups.items() if user_id in g["members"]}
        found = [
            dict(m) for m in _messages[last_seq:]
            if m["sender_id"] == user_id
            or m["recipient_id"] == user_id
            or (m["group_id"] is not None and m["group_id"] in my_groups)
        ]
        return found[:limit]


def _unknown_name(name):
    """Any other name the team's code asks for from DB.database gives a clear error."""
    def _missing(*args, **kwargs):
        raise StorageError(f"{name} is not available in the stand-in database")
    return _missing


def close():
    pass


# config.py is currently missing from the repo; supply the one value sync.py needs.
if not (Path(__file__).resolve().parent.parent / "config.py").exists():
    sys.modules["config"] = types.SimpleNamespace(REPLAY_BATCH_LIMIT=500)

_fake = types.ModuleType("DB.database")
for _function in (create_user, get_user_by_username, get_user_by_id, is_group_member,
                  get_group_members, store_message, get_messages_after, close):
    setattr(_fake, _function.__name__, _function)
_fake.StorageError = StorageError
_fake.UsernameTaken = UsernameTaken
_fake.__getattr__ = _unknown_name
_package = types.ModuleType("DB")
_package.__path__ = []
_package.database = _fake
sys.modules["DB"] = _package
sys.modules["DB.database"] = _fake

# --------------------------------------------------------------------------
# 2. The team's real code (imported AFTER the fake database is in place)
# --------------------------------------------------------------------------
from aiohttp import web                         # noqa: E402

from core import groups                         # noqa: E402


def _create_group(owner_id, group_name):
    with _lock:
        group_id = len(_groups) + 1
        _groups[group_id] = {"name": group_name, "owner": owner_id, "members": {owner_id}}
    return {"group_id": group_id, "group_name": group_name}


def _add_member(owner_id, group_id, new_user_id):
    with _lock:
        group = _groups.get(group_id)
        if group is None or group["owner"] != owner_id:
            raise groups.GroupError("Group not found or you are not its creator.")
        if new_user_id not in _users:
            raise groups.GroupError("User does not exist.")
        if new_user_id in group["members"]:
            return False
        group["members"].add(new_user_id)
        return True


groups.create_group_for_user = _create_group
groups.add_member_to_group = _add_member


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    import server                           # the team's real server.py (both protocols)
    web.run_app(server.create_app(), host="0.0.0.0", port=port)


if __name__ == "__main__":
    main()
