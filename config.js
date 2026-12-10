// Settings in one place. Change WS_URL when the real server is ready.
const CONFIG = {
  WS_URL: `ws://${location.hostname}:8765/ws`, // hostname works on phones too
  HTTP_URL: `http://${location.hostname}:8766`, // protocol B talks over normal HTTP
  ACK_TIMEOUT_MS: 5000, // wait this long for an ack before resending
  MAX_RETRIES: 3,       // resends before a message is marked failed
};