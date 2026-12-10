// Protocol B transport: HTTP + SSE.
// Receiving: one long-lived GET /events request; the server keeps sending events on it.
// Sending: a separate POST /send for each message; the reply is the ack.
// Same interface as WsTransport: connect(token), send(frame) -> bool, onMessage(cb), onStatus(cb), close()
class SseTransport {
  constructor(base) {
    this.base = base;
    this.getLastSeq = () => 0;   // ChatClient fills this in
    this.delay = 2000;           // reconnect wait, doubles up to 10 s
    this.closed = false;
    this.connected = false;
    this.messageCb = () => {};
    this.statusCb = () => {};
  }
  onMessage(cb) { this.messageCb = cb; }
  onStatus(cb) { this.statusCb = cb; }
  connect(token) { this.token = token; this.closed = false; this._open(); }

  async _open() {
    this.abort = new AbortController();
    try {
      // Replay is requested in the URL: "give me everything after last_seq".
      const res = await fetch(`${this.base}/events?last_seq=${this.getLastSeq()}`, {
        headers: { Authorization: `Bearer ${this.token}` },
        signal: this.abort.signal,
      });
      if (!res.ok) throw new Error("HTTP " + res.status);
      this.connected = true;
      this.delay = 2000;
      this.statusCb("open");

      // Read the stream. Events are separated by a blank line.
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
    } catch (err) {
      // connection failed or dropped; fall through to reconnect
    }
    this.connected = false;
    this.statusCb("closed");
    if (this.closed) return;
    setTimeout(() => { if (!this.closed) this._open(); }, this.delay);
    this.delay = Math.min(this.delay * 2, 10000);
  }

  // One SSE event looks like:  event: sync_done   /   id: 5   /   data: {...json...}
  _handleEvent(block) {
    let name = "message", data = "";
    for (const line of block.split("\n")) {
      if (line.startsWith("event:")) name = line.slice(6).trim();
      else if (line.startsWith("data:")) data += line.slice(5).trim();
    }
    if (name === "sync_done") return this.messageCb({ type: "sync_done" });
    try { if (data) this.messageCb(JSON.parse(data)); }
    catch (err) { console.warn("Bad event", data); }
  }

  send(frame) {
    if (frame.type === "sync") return true;   // not needed: replay was requested in the URL
    if (!this.connected) return false;
    fetch(`${this.base}/send`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${this.token}` },
      body: JSON.stringify(frame),
    })
      .then((r) => r.json())
      .then((ack) => this.messageCb(ack))     // the reply is the ack
      .catch(() => {});                        // no ack arrives, so the retry timer resends
    return true;
  }

  close() {
    this.closed = true;
    this.connected = false;
    if (this.abort) this.abort.abort();
  }
}