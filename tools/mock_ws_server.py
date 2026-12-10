"""Throwaway stand-in for the real server, so the client can be tested alone.
Speaks Protocol A from docs/message-spec.md. Run:  python mock_ws_server.py
Add --drop-first-ack to lose one ack and watch the client retry safely.
Needs:  pip install websockets
"""
import asyncio, json, sys
from datetime import datetime, timezone
from urllib.parse import urlparse, parse_qs
import websockets

DROP_FIRST_ACK = "--drop-first-ack" in sys.argv
store, seen, online = [], {}, {}   # all messages / (sender, client_msg_id) -> msg / user_id -> sockets
seq, dropped = 0, False

async def handler(ws):
    global seq, dropped
    path = ws.request.path if hasattr(ws, "request") else ws.path
    uid = parse_qs(urlparse(path).query).get("token", [None])[0]
    if not uid:
        return await ws.close()
    online.setdefault(uid, set()).add(ws)
    print("connected:", uid)
    try:
        async for raw in ws:
            f = json.loads(raw)
            if f["type"] == "sync":   # replay everything after last_seq that involves this user
                for m in store:
                    if m["seq"] > f["last_seq"] and uid in (m["from_user"], m["to_user"]):
                        await ws.send(json.dumps(m))
                await ws.send(json.dumps({"type": "sync_done", "latest_seq": seq}))
            elif f["type"] == "message":
                key = (uid, f["client_msg_id"])
                dup = key in seen         # same id again = a retry: do NOT store twice
                if not dup:
                    seq += 1
                    now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                    seen[key] = {"type": "message", "seq": seq, "client_msg_id": f["client_msg_id"], "from_user": uid,
                                 "to_user": f.get("to_user"), "group_id": None, "text": f["text"], "msg_type": "text", "sent_at": now}
                    store.append(seen[key])
                    for peer in online.get(f.get("to_user"), ()):
                        await peer.send(json.dumps(seen[key]))
                m = seen[key]
                print("message", m["seq"], "(duplicate)" if dup else "")
                if DROP_FIRST_ACK and not dropped:
                    dropped = True
                    print("  -> ack dropped on purpose"); continue
                await ws.send(json.dumps({"type": "ack", "client_msg_id": m["client_msg_id"], "seq": m["seq"],
                                          "sent_at": m["sent_at"], "duplicate": dup}))
    finally:
        online[uid].discard(ws)
        print("disconnected:", uid)

async def main():
    async with websockets.serve(handler, "0.0.0.0", 8765):
        print("Mock server on ws://0.0.0.0:8765")
        await asyncio.Future()

asyncio.run(main())
