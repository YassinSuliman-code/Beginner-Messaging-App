import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import asyncio
import logging

import config
import DB.database as database
from core.utils import to_utc_iso

logger = logging.getLogger(__name__)


async def sync_user(user_id, last_seen_seq, connection):
    """
    Fetch and send all messages missed by a user.

    `connection` is any object implementing the Connection interface
    (is_connected / send), not an aiohttp WebSocket directly.

    Returns the last sequence number successfully sent.
    """

    if (
        isinstance(last_seen_seq, bool)
        or not isinstance(last_seen_seq, int)
        or last_seen_seq < 0
    ):
        raise ValueError("last_seen_seq must be a non-negative integer.")

    last_seq = last_seen_seq

    while True:

        # Fetch the next batch of messages.
        try:
            messages = await asyncio.to_thread(
                database.get_messages_after,
                user_id,
                last_seq,
                limit=config.REPLAY_BATCH_LIMIT
            )
        except database.StorageError:
            logger.exception("Sync failed for user %s after seq %s", user_id, last_seq)

            # Tell the client, but keep the connection alive. It can reconnect
            # or ask again, and it will resume from its own last-seen seq.
            try:
                await connection.send({
                    "type": "error",
                    "error": "Unable to load missed messages right now."
                })
            except Exception:
                pass

            return last_seq

        # No more messages to synchronize.
        if not messages:
            break

        # Send messages individually to preserve their order.
        for message in messages:

            if not connection.is_connected:
                return last_seq

            event = {
                "type": "new_message",
                "client_msg_id": str(message["client_msg_id"]),
                "seq": message["seq"],
                "sender_id": message["sender_id"],
                "recipient_id": message["recipient_id"],
                "group_id": message["group_id"],
                "message_text": message["message_text"],
                "msg_type": message["msg_type"],
                "sent_at": to_utc_iso(message["sent_at"])
            }

            # send_wait (not send): a replay can be hundreds of messages, more than the
            # connection's outgoing queue holds. send_wait pauses until there is room
            # instead of dropping the client. It returns False if the connection closed.
            try:
                queued = await connection.send_wait(event)
            except Exception:
                queued = False

            if not queued:
                # The client left (or got stuck) mid-replay. Stop here; last_seq is
                # the last message that was really handed over.
                return last_seq

            # Advance only after the message was accepted for sending.
            last_seq = message["seq"]

        # If fewer messages than the batch limit were returned,
        # there cannot be another batch.
        if len(messages) < config.REPLAY_BATCH_LIMIT:
            break

    return last_seq