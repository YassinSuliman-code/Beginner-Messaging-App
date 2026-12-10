// MOCK DATA ONLY. Field names follow the Messages table in TextingAppDB.sql
// (client_msg_id, seq, sender/recipient ids, group_id, msg_type, sent_at).
// Delete this file once the real server is connected.
const ago = (min) => new Date(Date.now() - min * 60000).toISOString();

const MOCK = {
  meId: "A1B2C3",
  users: [
    { user_id: "B0B001", username: "bob" },
    { user_id: "CA2012", username: "carol" },
    { user_id: "D4V3ED", username: "dave" },
  ],
  groups: [{ group_id: 1, group_name: "Networks team" }],
  messages: [
    { client_msg_id: "m1", seq: 1, from_user: "B0B001", to_user: "A1B2C3", group_id: null, text: "Did you test on your phone yet?", msg_type: "text", sent_at: ago(42) },
    { client_msg_id: "m2", seq: 2, from_user: "A1B2C3", to_user: "B0B001", group_id: null, text: "Doing it now", msg_type: "text", sent_at: ago(40), status: "delivered" },
    { client_msg_id: "m3", seq: 3, from_user: "CA2012", to_user: "A1B2C3", group_id: null, text: "Lecture notes are on CMS", msg_type: "text", sent_at: ago(300) },
    { client_msg_id: "m4", seq: 4, from_user: "A1B2C3", to_user: null, group_id: 1, text: "Created the group", msg_type: "system", sent_at: ago(500) },
    { client_msg_id: "m5", seq: 5, from_user: "D4V3ED", to_user: null, group_id: 1, text: "Who owns the metrics page?", msg_type: "text", sent_at: ago(90) },
    { client_msg_id: "m6", seq: 6, from_user: "A1B2C3", to_user: null, group_id: 1, text: "Person 4, I think", msg_type: "text", sent_at: ago(88), status: "delivered" },
  ],
};
