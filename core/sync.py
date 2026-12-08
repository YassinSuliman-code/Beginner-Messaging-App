import config
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import DB.database as database

async def sync_user(user_id, last_seen_seq, ws):
    """
    Fetch and send all messages missed by a user.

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
        messages = database.get_messages_after(
            user_id,
            last_seq,
            limit=config.REPLAY_BATCH_LIMIT
        )

        # No more messages to synchronize.
        if not messages:
            break

        # Send messages individually to preserve their order.
        for message in messages:

            if ws.closed:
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
                "sent_at": message["sent_at"].isoformat()
            }

            await ws.send_json(event)

            # Advance only after successfully sending the message.
            last_seq = message["seq"]

        # If fewer messages than the batch limit were returned,
        # there cannot be another batch.
        if len(messages) < config.REPLAY_BATCH_LIMIT:
            break

    return last_seq
