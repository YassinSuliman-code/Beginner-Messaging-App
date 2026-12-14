// Translates between the client's internal frames and the server's frames.
const ProtocolMap = {
  toServer(f) {
    switch (f.type) {
      case "message":
        return {
          type: "send_message",
          client_msg_id: f.client_msg_id,
          recipient_id: f.to_user,
          group_id: f.group_id,
          message_text: f.text,
        };
      case "sync":
        return null; // login already carries last_seen_seq
      default:
        return f;
    }
  },

  fromServer(f) {
    switch (f.type) {
      case "new_message":
        return {
          type: "message",
          client_msg_id: f.client_msg_id,
          seq: f.seq,
          from_user: f.sender_id,
          to_user: f.recipient_id ?? null,
          group_id: f.group_id ?? null,
          text: f.message_text,
          msg_type: f.msg_type || "text",
          sent_at: f.sent_at,
        };
      case "message_ack":
        return { type: "ack", client_msg_id: f.client_msg_id, seq: f.seq, sent_at: f.sent_at };
      case "sync_complete":
        return { type: "sync_done", last_seq: f.last_seq };
      default:
        return f; // login_ok, login_error, error, pong, ...
    }
  },
};