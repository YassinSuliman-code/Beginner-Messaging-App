// The client's half of "no loss, no duplicates, catch up after disconnect".
// Works with ANY transport that has the same interface (WebSocket now, SSE later).
class ChatClient {
  constructor(transport, me, cfg, hooks) {
    Object.assign(this, { transport, me, cfg, hooks });
    this.pending = {};      // messages sent but not acked yet, by client_msg_id
    this.seen = new Set();  // client_msg_ids already on screen (client-side de-dup)
    this.lastSeq = 0;       // highest server seq number we have seen
    this.storageKey = "outbox_" + me.username;
    this.outbox = {};   // every message the server has not acked, including failed ones
  }
  start() {
    this.transport.onStatus((s) => { this.hooks.status(s); if (s === "open") this._onOpen(); });
    this.transport.onMessage((f) => this._onFrame(f));
    this.transport.getLastSeq = () => this.lastSeq;   // SSE needs this to ask for missed messages
    this.transport.onLogin((f) => {
    this.me.user_id = f.user_id;   // real id from the server
  if (this.hooks.loggedIn) this.hooks.loggedIn(f);});
 this.transport.onAuthError((msg) => { if (this.hooks.authError) this.hooks.authError(msg); });
    this.transport.connect({ username: this.me.username, password: this.me.password });
  }
  send(m) {
  this.seen.add(m.client_msg_id);
  this.outbox[m.client_msg_id] = m;
  this._save();   // save BEFORE sending, so a refresh cannot lose it
  this.pending[m.client_msg_id] = { m, tries: 0, timer: null };
  this._attempt(m.client_msg_id);
}
// Load unacked messages from before a refresh. _onOpen() will resend them.
restore() {
  try { this.outbox = JSON.parse(localStorage.getItem(this.storageKey)) || {}; }
  catch (err) { this.outbox = {}; }
  return Object.values(this.outbox).map((m) => {
    m.status = "sending";
    this.seen.add(m.client_msg_id);
    this.pending[m.client_msg_id] = { m, tries: 0, timer: null };
    return m;
  });
}
_save() {
  try { localStorage.setItem(this.storageKey, JSON.stringify(this.outbox)); }
  catch (err) { console.warn("Could not save outbox", err); }
}
  // One send attempt. If no ack comes back in time, this runs again with the SAME id.
  _attempt(id) {
    const p = this.pending[id];
    if (!p) return;
    clearTimeout(p.timer);
    if (p.tries > this.cfg.MAX_RETRIES) {
      p.m.status = "failed"; delete this.pending[id]; this.hooks.changed(); return;
    }
    const frame = { type: "message", client_msg_id: id, to_user: p.m.to_user, group_id: p.m.group_id, text: p.m.text };
    if (!this.transport.send(frame)) return;   // offline: wait, _onOpen will retry (not counted)
    p.tries++;
    p.timer = setTimeout(() => this._attempt(id), this.cfg.ACK_TIMEOUT_MS);
  }
  // On every (re)connect: ask for what we missed, and resend unacked messages.
  _onOpen() {
    this.transport.send({ type: "sync", last_seq: this.lastSeq });
    Object.keys(this.pending).forEach((id) => this._attempt(id));
  }
  _onFrame(f) {
    if (!["message", "ack", "sync_done"].includes(f.type)) {
  if (this.hooks.other) this.hooks.other(f);   // user_list, group_list, group_created, error...
  return;}
    if (f.type === "message" && f.seq > this.lastSeq) this.lastSeq = f.seq;
    const p = this.pending[f.client_msg_id];
    if (p && (f.type === "ack" || f.type === "message")) {  // an echo of our own message also counts as an ack
      clearTimeout(p.timer);
      delete this.pending[f.client_msg_id];
      delete this.outbox[f.client_msg_id];   // the server has it now
      this._save();
      Object.assign(p.m, { status: "delivered", seq: f.seq, sent_at: f.sent_at });
      this.hooks.changed();
      return;
    }
    if (f.type === "message" && !this.seen.has(f.client_msg_id)) {
      this.seen.add(f.client_msg_id);
      this.hooks.incoming(f);
    }
  }
}
