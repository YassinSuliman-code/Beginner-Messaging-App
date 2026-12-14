// Protocol A: WebSocket + JSON. Logs in as soon as the socket opens and reports
// "open" only after the server answers login_ok.
class WsTransport {
  constructor(url) {
    this.url = url;
    this.ws = null;
    this.delay = 2000;
    this.closed = false;
    this.loggedIn = false;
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
      this.loggedIn = false;
      this.statusCb("closed");
      if (this.closed) return;
      setTimeout(() => { if (!this.closed) this._open(); }, this.delay);
      this.delay = Math.min(this.delay * 2, 10000);
    };
  }

  send(frame) {
    if (!this.loggedIn || !this.ws || this.ws.readyState !== WebSocket.OPEN) return false;
    const out = ProtocolMap.toServer(frame);
    if (out) this.ws.send(JSON.stringify(out));
    return true;
  }

  close() { this.closed = true; if (this.ws) this.ws.close(); }
}
