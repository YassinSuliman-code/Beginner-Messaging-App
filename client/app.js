
// real transport (WebSocket / HTTP+SSE) later. Everything else should stay.
const $ = (id) => document.getElementById(id);
// Mock accounts until the real login exists (user_id matches the fake server).
let ACCOUNTS = [];   // other users, filled by the server's user_list
let pendingGroup = null;   // member ids waiting for group_created
let client = null; // ChatClient, created at login
const state = { me: null, messages: [], groups: [], active: null, nextSeq: 100 };

/* ---------- helpers ---------- */
// crypto.randomUUID only exists on HTTPS/localhost, so phones opening
// http://192.168.x.x need this fallback. The DB column requires a valid UUID.
function uuid() {
  if (crypto.randomUUID) return crypto.randomUUID();
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === "x" ? r : (r & 3) | 8).toString(16);
  });
}
const fmtTime = (iso) => new Date(iso).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
const nameOf = (id) => (id === state.me.user_id ? "You" : (ACCOUNTS.find((u) => u.user_id === id) || {}).username || id);

function show(id) {
  document.querySelectorAll(".screen").forEach((s) => s.classList.toggle("active", s.id === id));
}

/* ---------- chats: one per contact and per group ---------- */
// A chat key identifies one separate conversation log.
const keyOf = (m) => (m.group_id != null ? "g" + m.group_id : "u" + (m.from_user === state.me.user_id ? m.to_user : m.from_user));

function allChats() {
  const users = ACCOUNTS.filter((u) => u.user_id !== state.me.user_id).map((u) => ({ key: "u" + u.user_id, title: u.username, isGroup: false, user_id: u.user_id }));
  const groups = state.groups.map((g) => ({ key: "g" + g.group_id, title: g.group_name, isGroup: true, group_id: g.group_id }));
  return [...users, ...groups];
}
const logOf = (key) =>
  state.messages
    .filter((m) => keyOf(m) === key)
    .sort((a, b) => (a.seq ?? Infinity) - (b.seq ?? Infinity));

/* ---------- rendering ---------- */
function renderList() {
  const ul = $("chat-list");
  ul.innerHTML = "";
  const rows = allChats().map((c) => ({ c, last: logOf(c.key).slice(-1)[0] }));
  rows.sort((a, b) => (b.last ? +new Date(b.last.sent_at) : 0) - (a.last ? +new Date(a.last.sent_at) : 0));
  rows.forEach(({ c, last }) => {
    const li = document.createElement("li");
    li.innerHTML = `<div class="avatar ${c.isGroup ? "group" : ""}"></div>
      <div class="row-text"><div class="row-top"><strong></strong><time></time></div><div class="preview"></div></div>`;
    li.querySelector(".avatar").textContent = c.title[0].toUpperCase();
    li.querySelector("strong").textContent = c.title;
    li.querySelector("time").textContent = last ? fmtTime(last.sent_at) : "";
    li.querySelector(".preview").textContent = last ? last.text : "No messages yet";
    li.onclick = () => openChat(c);
    ul.appendChild(li);
  });
}

const STATUS = { sending: "Sending…", delivered: "Delivered", failed: "Failed. Tap to retry" };

function renderChat() {
  const box = $("messages");
  box.innerHTML = "";
  const log = logOf(state.active.key);
  if (!log.length) box.innerHTML = '<p class="empty">No messages yet. Say hello.</p>';
  log.forEach((m) => {
    const mine = m.from_user === state.me.user_id;
    const div = document.createElement("div");
    div.className = "msg" + (m.msg_type === "system" ? " system" : mine ? " mine " + m.status : "");
    if (m.msg_type !== "system" && state.active.isGroup && !mine) {
      const who = document.createElement("span");
      who.className = "who";
      who.textContent = nameOf(m.from_user);
      div.appendChild(who);
    }
    div.appendChild(document.createTextNode(m.text));
    if (m.msg_type !== "system") {
      const meta = document.createElement("span");
      meta.className = "meta";
      meta.textContent = fmtTime(m.sent_at) + (mine ? " · " + STATUS[m.status] : "");
      div.appendChild(meta);
    }
    if (m.status === "failed") div.onclick = () => deliver(m); // retry reuses the SAME client_msg_id
    box.appendChild(div);
  });
  box.scrollTop = box.scrollHeight;
}

function refresh() {
  renderList();
  if (state.active) renderChat();
}

/* ---------- actions ---------- */
function openChat(c) {
  state.active = c;
  $("chat-title").textContent = c.title;
  show("chat");
  renderChat();
}

function sendMessage(text) {
  const c = state.active;
  const m = {
    client_msg_id: uuid(), // unique per message; the server de-duplicates on it
    from_user: state.me.user_id,
    to_user: c.isGroup ? null : c.user_id, // exactly one of to_user / group_id, as in the DB
    group_id: c.isGroup ? c.group_id : null,
    text, msg_type: "text", seq: null,
    sent_at: new Date().toISOString(),
    status: "sending",
  };
  state.messages.push(m);
  deliver(m);
}

// Hand a message to the reliability layer: it sends, waits for the ack, retries.
function deliver(m) { m.status = "sending"; client.send(m); refresh(); }

$("register-btn").onclick = () => {
  const form = $("login-form");
  if (!form.reportValidity()) return;

  const button = $("register-btn");
  const username = $("username").value.trim();
  const password = $("password").value;
  let finished = false;
  let socket;

  const finish = (message, logIn = false) => {
    if (finished) return;
    finished = true;
    button.disabled = false;
    if (message) $("login-msg").textContent = message;
    if (socket) socket.close();
    if (logIn) form.requestSubmit();
  };

  button.disabled = true;
  $("login-msg").textContent = "Creating account…";

  try {
    socket = new WebSocket(CONFIG.WS_URL);
  } catch (error) {
    finish("Could not connect to the server.");
    return;
  }

  socket.onopen = () => socket.send(JSON.stringify({
    type: "register", username, password
  }));
  socket.onmessage = (event) => {
    let frame;
    try { frame = JSON.parse(event.data); }
    catch (error) { finish("The server returned an invalid response."); return; }

    if (frame.type === "register_ok") finish("", true);
    else if (frame.type === "register_error" || frame.type === "error") {
      finish(frame.error || "Registration failed.");
    }
  };
  socket.onerror = () => finish("Could not connect to the server.");
  socket.onclose = () => {
    if (!finished) finish("Connection closed before registration completed.");
  };
};
/* ---------- wiring ---------- */
$("login-form").onsubmit = (e) => {
  e.preventDefault();
  $("login-msg").textContent = "";
  const me = { user_id: null, username: $("username").value.trim(), password: $("password").value };
  state.me = me;
  state.messages = [];
  state.groups = [];
  ACCOUNTS = [];
  const useSse = $("protocol").value === "sse";
  const transport = useSse ? new SseTransport(CONFIG.HTTP_URL) : new WsTransport(CONFIG.WS_URL);
  $("me-label").textContent = me.username + " · Protocol " + (useSse ? "B" : "A");
  client = new ChatClient(transport, me, CONFIG, {
    incoming: (f) => { if (f.from_user === me.user_id) f.status = "delivered"; state.messages.push(f); refresh(); },
    changed: refresh,
    status: (st) => { $("conn-banner").hidden = st === "open" || $("login").classList.contains("active"); },
    loggedIn: () => {
      renderList();
      if ($("login").classList.contains("active")) show("list");
    },
    authError: (msg) => {
      $("login-msg").textContent = msg;
      $("conn-banner").hidden = true;
      show("login");
    },
    other: onServerFrame,
  });
  state.messages.push(...client.restore());
  client.start();
};

function onServerFrame(f) {
  if (f.type === "user_list") { ACCOUNTS = f.users; refresh(); }
  else if (f.type === "group_list") { state.groups = f.groups; refresh(); }
  else if (f.type === "group_created") {
    state.groups.push({ group_id: f.group_id, group_name: f.group_name });
    if (pendingGroup) {
      pendingGroup.forEach((id) => client.transport.send({ type: "add_group_member", group_id: f.group_id, user_id: id }));
      pendingGroup = null;
      renderList();
      openChat({ key: "g" + f.group_id, title: f.group_name, isGroup: true, group_id: f.group_id });
    }
  }
  else if (f.type === "error" && pendingGroup) {
    $("ng-error").textContent = f.error; $("ng-error").hidden = false; pendingGroup = null;
  }
}
$("back").onclick = () => { state.active = null; renderList(); show("list"); };
$("send-form").onsubmit = (e) => {
  e.preventDefault();
  const text = $("text").value;          // sent untrimmed
  if (!text.trim()) return;              // trim only to reject empty messages
  $("text").value = "";
  sendMessage(text);
};
// Enter sends, Shift+Enter adds a new line
$("text").addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); $("send-form").requestSubmit(); }
});

/* ---------- create group ---------- */
// Later: replace the body with  POST /groups {group_name, member_ids}  and use the returned group_id.


$("new-group").onclick = () => {
  const ul = $("ng-members");
  ul.innerHTML = "";
  ACCOUNTS.filter((u) => u.user_id !== state.me.user_id).forEach((u) => {
    const li = document.createElement("li");
    li.innerHTML = '<label><input type="checkbox"><span></span></label>';
    li.querySelector("input").value = u.user_id;
    li.querySelector("span").textContent = u.username;
    ul.appendChild(li);
  });
  $("ng-name").value = "";
  $("ng-error").hidden = true;
  show("newgroup");
};
$("ng-back").onclick = () => show("list");
$("ng-form").onsubmit = (e) => {
  e.preventDefault();
  const name = $("ng-name").value.trim();
  const ids = [...document.querySelectorAll("#ng-members input:checked")].map((i) => i.value);
  if (!name) return;
  if (!ids.length) { $("ng-error").textContent = "Pick at least one member."; $("ng-error").hidden = false; return; }
  $("ng-error").hidden = true;
  pendingGroup = ids;
  client.transport.send({ type: "create_group", group_name: name });   // the reply is handled in onServerFrame
};
