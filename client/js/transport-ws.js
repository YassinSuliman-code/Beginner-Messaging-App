// Protocol A transport: WebSocket + JSON. Only knows how to move frames;
// it knows nothing about acks, retries or the UI.
// Interface: connect(token), send(frame) -> bool, onMessage(cb), onStatus(cb), close()
class WsTransport {
  constructor(url) {
    this.url = url;
    this.ws = null;
    this.delay = 2000;     // reconnect wait, doubles up to 10 s
    this.closed = false;
    this.messageCb = () => {};
    this.statusCb = () => {};
  }
  onMessage(cb) { this.messageCb = cb; }
  onStatus(cb) { this.statusCb = cb; }
  connect(token) { this.token = token; this.closed = false; this._open(); }
  _open() {
    this.ws = new WebSocket(`${this.url}?token=${encodeURIComponent(this.token)}`);
    this.ws.onopen = () => { this.delay = 2000; this.statusCb("open"); };
    this.ws.onmessage = (e) => {
      try { this.messageCb(JSON.parse(e.data)); } catch (err) { console.warn("Bad frame", e.data); }
    };
    this.ws.onclose = () => {
      this.statusCb("closed");
      if (this.closed) return;
      setTimeout(() => { if (!this.closed) this._open(); }, this.delay);   // auto-reconnect
      this.delay = Math.min(this.delay * 2, 10000);
    };
  }
  send(frame) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return false;
    this.ws.send(JSON.stringify(frame));
    return true;
  }
  close() { this.closed = true; if (this.ws) this.ws.close(); }
}
