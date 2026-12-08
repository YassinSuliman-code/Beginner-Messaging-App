import uuid
import registry
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import DB.database as database

async def _send_to_connection(connection, data):
    """Send JSON data to a WebSocket connection."""

    try:
        if connection.closed:
            return False

        await connection.send_json(data)
        return True

    except Exception:
        return False


async def _deliver_to_user(user_id, data, exclude_connection=None):
    """Deliver a message to all active connections of a user."""

    connections = registry.get_user_connections(user_id)

    for connection in connections:
        if connection is exclude_connection:
            continue

        success = await _send_to_connection(connection, data)

        if not success:
            registry.remove_connection(user_id, connection)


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
        await sender_ws.send_json({
            "type": "error",
            "error": "Invalid message format."
        })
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
        await sender_ws.send_json({
            "type": "error",
            "error": "Invalid client_msg_id."
        })
        return

    # Validate the message text.
    if (
        not isinstance(message_text, str)
        or not message_text.strip()
        or len(message_text) > 4000
    ):
        await sender_ws.send_json({
            "type": "error",
            "error": "Message must contain between 1 and 4000 characters."
        })
        return

    # Only allow regular text messages from clients.
    if msg_type != "text":
        await sender_ws.send_json({
            "type": "error",
            "error": "Invalid message type."
        })
        return

    # Exactly one target must be provided.
    if (recipient_id is None) == (group_id is None):
        await sender_ws.send_json({
            "type": "error",
            "error": "Specify exactly one recipient or group."
        })
        return

    # --------------------------------------------------
    # 2. Validate the message recipient
    # --------------------------------------------------

    if recipient_id is not None:
        if (
            not isinstance(recipient_id, str)
            or len(recipient_id) != 6
        ):
            await sender_ws.send_json({
                "type": "error",
                "error": "Invalid recipient ID."
            })
            return

        recipient = database.get_user_by_id(recipient_id)

        if recipient is None:
            await sender_ws.send_json({
                "type": "error",
                "error": "Recipient does not exist."
            })
            return

    else:
        if (
            isinstance(group_id, bool)
            or not isinstance(group_id, int)
            or group_id <= 0
        ):
            await sender_ws.send_json({
                "type": "error",
                "error": "Invalid group ID."
            })
            return

        # Make sure the sender belongs to the group.
        if not database.is_group_member(
            group_id,
            authenticated_user_id
        ):
            await sender_ws.send_json({
                "type": "error",
                "error": "You are not a member of this group."
            })
            return

    # --------------------------------------------------
    # 3. Store the message
    # --------------------------------------------------

    try:
        stored_message = database.store_message(
            client_msg_id=client_msg_id,
            sender_id=authenticated_user_id,
            recipient_id=recipient_id,
            group_id=group_id,
            message_text=message_text,
            msg_type=msg_type
        )

    except database.StorageError:
        await sender_ws.send_json({
            "type": "error",
            "error": "Unable to store message."
        })
        return

    # --------------------------------------------------
    # 4. Acknowledge the sender
    # --------------------------------------------------

    sent_at = stored_message["sent_at"]

    ack = {
        "type": "message_ack",
        "client_msg_id": str(client_msg_id),
        "seq": stored_message["seq"],
        "sent_at": sent_at.isoformat(),
        "duplicate": stored_message["duplicate"]
    }

    await sender_ws.send_json(ack)

    # A duplicate has already been delivered previously.
    # Acknowledge it, but do not broadcast it again.
    if stored_message["duplicate"]:
        return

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
        "sent_at": sent_at.isoformat()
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

    else:
        # Group message: deliver to every group member.
        members = database.get_group_members(group_id)

        for member_id in members:
            await _deliver_to_user(
                member_id,
                message_event,
                exclude_connection=(
                    sender_ws if member_id == authenticated_user_id
                    else None
                )
            )
