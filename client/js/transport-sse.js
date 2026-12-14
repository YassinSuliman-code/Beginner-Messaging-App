// Protocol B: HTTP + SSE. Receive on GET /events, send with POST /send.
// Flow: stream_open (gives session_id) -> POST login -> login_ok on the stream.
class SseTransport {
  constructor(base) {
    this.base = base;
    this.delay = 2000;
    this.closed = false;
    this.loggedIn = false;
    this.sessionId = null;
    this.getLastSeq = () => 0;
    this.messageCb = () => {};
    this.statusCb = () => {};
    this.loginCb = () => {};
    this.authErrorCb = () => {};
  }
  onMessage(cb) { this.messageCb = cb; }
  onStatus(cb) { this.statusCb = cb; }
  onLogin(cb) { this.loginCb = cb; }
  onAuthError(cb) { this.authErrorCb = cb; }

  connect(creds) { this.creds = creds; this.closed = false; this._open(); }

  async _open() {
    this.abort = new AbortController();
    try {
      const res = await fetch(`${this.base}/events`, { signal: this.abort.signal });
      if (!res.ok) throw new Error("HTTP " + res.status);
      this.delay = 2000;

      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buf = "";
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        let i;
        while ((i = buf.indexOf("\n\n")) >= 0) {
          this._handleEvent(buf.slice(0, i));
          buf = buf.slice(i + 2);
        }
      }
    } catch (err) { /* dropped; reconnect below */ }

    this.loggedIn = false;
    this.sessionId = null;
    this.statusCb("closed");
    if (this.closed) return;
    setTimeout(() => { if (!this.closed) this._open(); }, this.delay);
    this.delay = Math.min(this.delay * 2, 10000);
  }

  _handleEvent(block) {
    let data = "";
    for (const line of block.split("\n")) {
      if (line.startsWith("data:")) data += line.slice(5).trim();
    }
    if (!data) return;                       // keepalive comment
    let f;
    try { f = JSON.parse(data); } catch (err) { console.warn("Bad event", data); return; }

    if (f.type === "stream_open") {
      this.sessionId = f.session_id;
      this._post({
        type: "login",
        username: this.creds.username,
        password: this.creds.password,
        last_seen_seq: this.getLastSeq(),
      });
      return;
    }
    f = ProtocolMap.fromServer(f);
    if (f.type === "login_ok") { this.loggedIn = true; this.loginCb(f); this.statusCb("open"); return; }
    if (f.type === "login_error") { this.authErrorCb(f.error); this.close(); return; }
    this.messageCb(f);
  }

  _post(obj) {
    fetch(`${this.base}/send`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ...obj, session_id: this.sessionId }),
    }).catch(() => {});   // no ack comes back, so the retry timer resends
  }

  send(frame) {
    if (!this.loggedIn || !this.sessionId) return false;
    const out = ProtocolMap.toServer(frame);
    if (out) this._post(out);
    return true;
  }

  close() {
    this.closed = true;
    this.loggedIn = false;
    if (this.abort) this.abort.abort();
  }
}
