import sys
from pathlib import Path

# Put the project root on the path BEFORE importing project modules.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import asyncio
import logging
import time
import uuid

import DB.database as database
from core import registry, stats
from core.utils import to_utc_iso

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
async def _run_db(func, *args, **kwargs):
    """Run a blocking database function in a worker thread.

    pyodbc blocks, and blocking inside an async handler freezes EVERY connected
    client until the query finishes. asyncio.to_thread moves the call off the event
    loop. database.py already holds a lock, so calls from several threads are safe.
    """
    return await asyncio.to_thread(func, *args, **kwargs)


async def _send_to_connection(connection, data):
    """Send a dict through a Connection. Returns True on success, False otherwise.

    Uses the Connection interface (is_connected / send), not aiohttp-specific methods,
    so it works for any protocol Person 2 implements. Never raises.
    """

    try:
        if not connection.is_connected:
            return False

        # send() returns False (instead of raising) when the connection is closed or
        # the client is too far behind. Only an explicit False counts as a failure.
        result = await connection.send(data)
        return result is not False

    except Exception:
        return False


async def _send_error(connection, message):
    """Send an error event to a client. Never raises (the client may have left)."""
    await _send_to_connection(connection, {
        "type": "error",
        "error": message
    })


async def _deliver_to_user(user_id, data, exclude_connection=None):
    """Deliver a message to all active connections of a user."""

    connections = registry.get_user_connections(user_id)

    for connection in connections:
        if connection is exclude_connection:
            continue

        success = await _send_to_connection(connection, data)

        if success:
            stats.count("messages_delivered", connection.protocol)
        else:
            stats.count("send_failures", connection.protocol)
            registry.remove_connection(user_id, connection)


# --------------------------------------------------------------------------
# Routing
# --------------------------------------------------------------------------
async def route_message(authenticated_user_id, sender_ws, payload):
    """
    Validate, store, acknowledge, and deliver an incoming message.

    authenticated_user_id comes from the authenticated connection,
    not from the client's message payload.
    """

    # --------------------------------------------------
    # 1. Validate the incoming payload
    # --------------------------------------------------

    if not isinstance(payload, dict):
        await _send_error(sender_ws, "Invalid message format.")
        return

    client_msg_id = payload.get("client_msg_id")
    recipient_id = payload.get("recipient_id")
    group_id = payload.get("group_id")
    message_text = payload.get("message_text")
    msg_type = payload.get("msg_type", "text")

    # Validate the client message ID.
    try:
        client_msg_id = uuid.UUID(str(client_msg_id))
    except (ValueError, TypeError, AttributeError):
        await _send_error(sender_ws, "Invalid client_msg_id.")
        return

    # Validate the message text.
    if (
        not isinstance(message_text, str)
        or not message_text.strip()
        or len(message_text) > 4000
    ):
        await _send_error(
            sender_ws, "Message must contain between 1 and 4000 characters."
        )
        return

    # Only allow regular text messages from clients.
    if msg_type != "text":
        await _send_error(sender_ws, "Invalid message type.")
        return

    # Exactly one target must be provided.
    if (recipient_id is None) == (group_id is None):
        await _send_error(sender_ws, "Specify exactly one recipient or group.")
        return

    # --------------------------------------------------
    # 2. Validate the message recipient
    # --------------------------------------------------

    if recipient_id is not None:
        if (
            not isinstance(recipient_id, str)
            or len(recipient_id) != 6
        ):
            await _send_error(sender_ws, "Invalid recipient ID.")
            return

        try:
            recipient = await _run_db(database.get_user_by_id, recipient_id)
        except database.StorageError:
            logger.exception("Could not look up recipient %s", recipient_id)
            await _send_error(sender_ws, "Server error, please try again.")
            return

        if recipient is None:
            await _send_error(sender_ws, "Recipient does not exist.")
            return

    else:
        if (
            isinstance(group_id, bool)
            or not isinstance(group_id, int)
            or group_id <= 0
        ):
            await _send_error(sender_ws, "Invalid group ID.")
            return

        # Make sure the sender belongs to the group.
        try:
            is_member = await _run_db(
                database.is_group_member,
                group_id,
                authenticated_user_id
            )
        except database.StorageError:
            logger.exception("Could not check membership of group %s", group_id)
            await _send_error(sender_ws, "Server error, please try again.")
            return

        if not is_member:
            await _send_error(sender_ws, "You are not a member of this group.")
            return

    # --------------------------------------------------
    # 3. Store the message
    # --------------------------------------------------

    # METRICS (Person 4): one valid message arrived from this protocol.
    stats.count("messages_received", sender_ws.protocol)

    try:
        # METRICS (Person 4): time the database write.
        started = time.perf_counter()
        stored_message = await _run_db(
            database.store_message,
            client_msg_id=client_msg_id,
            sender_id=authenticated_user_id,
            recipient_id=recipient_id,
            group_id=group_id,
            message_text=message_text,
            msg_type=msg_type
        )
        stats.observe("db_store_ms", (time.perf_counter() - started) * 1000)

    except (database.StorageError, ValueError):
        logger.exception("Could not store message %s", client_msg_id)
        await _send_error(sender_ws, "Unable to store message.")
        return

    # --------------------------------------------------
    # 4. Acknowledge the sender
    # --------------------------------------------------

    sent_at = to_utc_iso(stored_message["sent_at"])

    ack = {
        "type": "message_ack",
        "client_msg_id": str(client_msg_id),
        "seq": stored_message["seq"],
        "sent_at": sent_at,
        "duplicate": stored_message["duplicate"]
    }

    # If the sender vanished, the message is still safely stored, so carry on
    # and deliver it. (The sender will see it on their next sync.)
    await _send_to_connection(sender_ws, ack)

    # A duplicate has already been delivered previously.
    # Acknowledge it, but do not broadcast it again.
    if stored_message["duplicate"]:
        stats.count("duplicates", sender_ws.protocol)   # METRICS (Person 4)
        return

    stats.count("messages_stored", sender_ws.protocol)  # METRICS (Person 4)

    # --------------------------------------------------
    # 5. Prepare the message for delivery
    # --------------------------------------------------

    message_event = {
        "type": "new_message",
        "client_msg_id": str(client_msg_id),
        "seq": stored_message["seq"],
        "sender_id": authenticated_user_id,
        "recipient_id": recipient_id,
        "group_id": group_id,
        "message_text": message_text,
        "msg_type": msg_type,
        "sent_at": sent_at
    }

    # --------------------------------------------------
    # 6. Deliver to the recipient or group members
    # --------------------------------------------------

    if recipient_id is not None:
        # Private message: deliver to the recipient.
        await _deliver_to_user(
            recipient_id,
            message_event,
            exclude_connection=(
                sender_ws if recipient_id == authenticated_user_id
                else None
            )
        )

        # also deliver to the sender's OTHER devices.
        if recipient_id != authenticated_user_id:
            await _deliver_to_user(
                authenticated_user_id,
                message_event,
                exclude_connection=sender_ws
            )

    else:
        # Group message: deliver to every group member.
        try:
            members = await _run_db(database.get_group_members, group_id)
        except database.StorageError:
            # The message is already stored and acknowledged, so nothing is lost:
            # members will receive it the next time they sync.
            logger.exception("Could not load members of group %s", group_id)
            return

        for member_id in members:
            await _deliver_to_user(
                member_id,
                message_event,
                exclude_connection=(
                    sender_ws if member_id == authenticated_user_id
                    else None
                )
            )