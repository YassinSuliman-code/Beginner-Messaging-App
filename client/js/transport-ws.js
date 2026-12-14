// Protocol A: WebSocket + JSON. Logs in as soon as the socket opens and reports
// "open" only after the server answers login_ok.
class WsTransport {
  constructor(url) {
    this.url = url;
    this.ws = null;
    this.delay = 2000;
    this.closed = false;
    this.loggedIn = false;
    this.pingTimer = null;
    this.getLastSeq = () => 0;       // ChatClient fills this in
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

  _open() {
    this.ws = new WebSocket(this.url);
    this.ws.onopen = () => {
      this.delay = 2000;
      this._startPing();
      this.ws.send(JSON.stringify({
        type: "login",
        username: this.creds.username,
        password: this.creds.password,
        last_seen_seq: this.getLastSeq(),
      }));
    };
    this.ws.onmessage = (e) => {
      let f;
      try { f = ProtocolMap.fromServer(JSON.parse(e.data)); }
      catch (err) { console.warn("Bad frame", e.data); return; }
      if (f.type === "login_ok") { this.loggedIn = true; this.loginCb(f); this.statusCb("open"); return; }
      if (f.type === "login_error") { this.authErrorCb(f.error); this.close(); return; }
      this.messageCb(f);
    };
    this.ws.onclose = () => {
      this._stopPing();
      this.loggedIn = false;
      this.statusCb("closed");
      if (this.closed) return;
      setTimeout(() => { if (!this.closed) this._open(); }, this.delay);
      this.delay = Math.min(this.delay * 2, 10000);
    };
  }

  // Browsers cannot send protocol-level ping frames, so send an app-level one.
  // The server answers {"type":"pong"} and resets its idle timer (CONNECTION_TIMEOUT = 90 s).
  _startPing() {
    this._stopPing();
    const every = (typeof CONFIG !== "undefined" && CONFIG.PING_INTERVAL_MS) || 25000;
    this.pingTimer = setInterval(() => {
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: "ping" }));
      }
    }, every);
  }
  _stopPing() { clearInterval(this.pingTimer); this.pingTimer = null; }

  send(frame) {
    if (!this.loggedIn || !this.ws || this.ws.readyState !== WebSocket.OPEN) return false;
    const out = ProtocolMap.toServer(frame);
    if (out) this.ws.send(JSON.stringify(out));
    return true;
  }

  close() { this.closed = true; this._stopPing(); if (this.ws) this.ws.close(); }
}
