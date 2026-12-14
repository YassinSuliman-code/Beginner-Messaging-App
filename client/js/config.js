// Settings in one place. Change WS_URL when the real server is ready.
const CONFIG = {
  WS_URL: `ws://${location.host}/ws`, // same server and port as the page
  HTTP_URL: `http://${location.host}`, // protocol B uses the same server
  ACK_TIMEOUT_MS: 5000, // wait this long for an ack before resending
  MAX_RETRIES: 3,       // resends before a message is marked failed
  PING_INTERVAL_MS: 25000, // heartbeat; must stay well under the server's 90 s CONNECTION_TIMEOUT
};
