"""
loadtest.py - scripted test client (Person 4). Works against the stand-in server or the
team's real server, as long as it speaks WebSocket + JSON with the messages in session.py.

    python tests/loadtest.py latency   --count 100
    python tests/loadtest.py duplicate
    python tests/loadtest.py reconnect --count 100        (try 499, 500, 501 for batch edges)
    python tests/loadtest.py scale     --n 10 --count 20
    python tests/loadtest.py group     --count 50         (group sizes 2, 3, 4)
    python tests/loadtest.py all

Add --protocol sse to run the same test over HTTP + SSE (Protocol B).

Add --url ws://<laptop-ip>:8000/ws to test over Wi-Fi. All fake clients run in this one
script on one computer, so every time is measured with a single clock (no phone-clock error).
"""
import argparse
import asyncio
import json
import random
import string
import time
import uuid

import aiohttp

PASSWORD = "benchpass123"
RUN_ID = "".join(random.choices(string.ascii_lowercase, k=5))   # keeps usernames unique per run


def summary(values_ms):
    """avg / median / p95 / max of a list of milliseconds."""
    if not values_ms:
        return "no data"
    ordered = sorted(values_ms)
    p95 = ordered[int(0.95 * (len(ordered) - 1))]
    avg = sum(ordered) / len(ordered)
    median = ordered[len(ordered) // 2]
    return f"avg {avg:.1f} | median {median:.1f} | p95 {p95:.1f} | max {ordered[-1]:.1f} ms  (n={len(ordered)})"


class Client:
    """One fake user with one WebSocket connection."""

    def __init__(self, http, url, name):
        self.http, self.url, self.name = http, url, name
        self.ws = None
        self.user_id = None
        self.last_seq = 0

    async def connect(self):
        self.ws = await self.http.ws_connect(self.url)

    async def close(self):
        if self.ws is not None and not self.ws.closed:
            await self.ws.close()

    async def send(self, payload):
        await self.ws.send_str(json.dumps(payload))

    async def read(self, timeout=10):
        message = await asyncio.wait_for(self.ws.receive(), timeout)
        if message.type != aiohttp.WSMsgType.TEXT:
            raise ConnectionError(f"{self.name}: connection closed ({message.type})")
        return json.loads(message.data)

    async def wait_for(self, predicate, timeout=10):
        """Read messages until predicate(message) is true, and return that message."""
        while True:
            message = await self.read(timeout)
            if predicate(message):
                return message

    async def register(self):
        await self.send({"type": "register", "username": self.name, "password": PASSWORD})
        reply = await self.wait_for(lambda m: m["type"] in ("register_ok", "register_error"), 60)
        if reply["type"] == "register_error" and "taken" not in reply["error"]:
            raise RuntimeError(f"register failed: {reply}")

    async def login(self, last_seen_seq=0):
        """Log in, then read the replayed history up to sync_complete.

        Returns (login_seconds, replayed_messages, replay_seconds)."""
        started = time.perf_counter()
        await self.send({"type": "login", "username": self.name,
                         "password": PASSWORD, "last_seen_seq": last_seen_seq})
        reply = await self.wait_for(lambda m: m["type"] in ("login_ok", "login_error"), 60)
        if reply["type"] != "login_ok":
            raise RuntimeError(f"login failed: {reply}")
        self.user_id = reply["user_id"]
        login_seconds = time.perf_counter() - started

        replay_started = time.perf_counter()
        replayed = []
        while True:
            message = await self.read(60)
            if message["type"] == "new_message":
                replayed.append(message)
            elif message["type"] == "sync_complete":
                break
        return login_seconds, replayed, time.perf_counter() - replay_started


async def make_clients(http, url, count, tag):
    """Create `count` users: connect, register, log in (all concurrently)."""
    clients = [CLIENT_CLASS(http, url, f"{tag}{RUN_ID}{i}") for i in range(count)]
    await asyncio.gather(*(c.connect() for c in clients))
    await asyncio.gather(*(c.register() for c in clients))
    results = await asyncio.gather(*(c.login() for c in clients))
    return clients, [r[0] * 1000 for r in results]


async def send_text(sender, receiver, client_msg_id=None):
    """Send one message; return (ack_ms, delivery_ms, ack, delivered_message)."""
    cid = client_msg_id or str(uuid.uuid4())
    started = time.perf_counter()
    await sender.send({"type": "send_message", "client_msg_id": cid,
                       "recipient_id": receiver.user_id, "message_text": "ping"})

    async def got_ack():
        ack = await sender.wait_for(lambda m: m["type"] == "message_ack" and m["client_msg_id"] == cid)
        return (time.perf_counter() - started) * 1000, ack

    async def got_message():
        msg = await receiver.wait_for(lambda m: m["type"] == "new_message" and m["client_msg_id"] == cid)
        return (time.perf_counter() - started) * 1000, msg

    (ack_ms, ack), (delivery_ms, msg) = await asyncio.gather(got_ack(), got_message())
    receiver.last_seq = max(receiver.last_seq, msg["seq"])
    return ack_ms, delivery_ms, ack, msg


async def send_only(sender, receiver_id, cid):
    """Send a message to an offline user and wait only for the sender's ack."""
    await sender.send({"type": "send_message", "client_msg_id": cid,
                       "recipient_id": receiver_id, "message_text": "while you were away"})
    return await sender.wait_for(lambda m: m["type"] == "message_ack" and m["client_msg_id"] == cid)


class SseClient(Client):
    """Same user actions, over Protocol B: receive on GET /events, send with POST /send."""

    async def connect(self):
        self.base = self.url.replace("ws://", "http://").rsplit("/", 1)[0]
        self.stream = await self.http.get(self.base + "/events",
                                          timeout=aiohttp.ClientTimeout(total=None))
        self.session_id = (await self.read())["session_id"]      # first event: stream_open

    async def close(self):
        self.stream.close()

    async def send(self, payload):
        async with self.http.post(self.base + "/send",
                                  json={**payload, "session_id": self.session_id}) as response:
            response.raise_for_status()

    async def read(self, timeout=10):
        async def next_data():
            while True:                       # skip "event:", blank and keepalive lines
                line = await self.stream.content.readline()
                if not line:
                    raise ConnectionError(f"{self.name}: stream closed")
                if line.startswith(b"data:"):
                    return json.loads(line[5:])
        return await asyncio.wait_for(next_data(), timeout)


CLIENT_CLASS = Client       # changed to SseClient by --protocol sse


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------
async def test_latency(http, url, count):
    (a, b), logins = await make_clients(http, url, 2, "lat")
    acks, deliveries = [], []
    for _ in range(count):
        ack_ms, delivery_ms, _, _ = await send_text(a, b)
        acks.append(ack_ms)
        deliveries.append(delivery_ms)
    print(f"LATENCY  ({count} messages, A -> B)")
    print("  time to ack (stored):    ", summary(acks))
    print("  time to delivery to B:   ", summary(deliveries))
    print("  login time (separate):   ", summary(logins))
    await a.close(); await b.close()


async def test_duplicate(http, url):
    (a, b), _ = await make_clients(http, url, 2, "dup")
    cid = str(uuid.uuid4())
    _, _, first_ack, _ = await send_text(a, b, cid)             # first send: stored + delivered
    await a.send({"type": "send_message", "client_msg_id": cid,   # same ID again = a retry
                  "recipient_id": b.user_id, "message_text": "ping"})
    second_ack = await a.wait_for(lambda m: m["type"] == "message_ack" and m["client_msg_id"] == cid)
    try:
        extra = await b.wait_for(lambda m: m["type"] == "new_message", timeout=1.0)
    except asyncio.TimeoutError:
        extra = None
    ok = (first_ack["duplicate"] is False and second_ack["duplicate"] is True
          and second_ack["seq"] == first_ack["seq"] and extra is None)
    print("DUPLICATE  (same client_msg_id sent twice)")
    print(f"  first ack duplicate={first_ack['duplicate']}, second ack duplicate={second_ack['duplicate']}, "
          f"same seq={second_ack['seq'] == first_ack['seq']}, extra delivery to B={extra is not None}")
    print("  RESULT:", "PASS" if ok else "FAIL")
    await a.close(); await b.close()


async def test_reconnect(http, url, count):
    (a, b), _ = await make_clients(http, url, 2, "rec")
    await send_text(a, b)                                       # B has seen at least one message
    seen_seq = b.last_seq
    await b.close()                                             # B goes offline

    sent = [str(uuid.uuid4()) for _ in range(count)]
    for cid in sent:                                            # A keeps sending
        await send_only(a, b.user_id, cid)

    b2 = CLIENT_CLASS(http, url, b.name)                              # B comes back
    await b2.connect()
    started = time.perf_counter()
    _, replayed, replay_seconds = await b2.login(last_seen_seq=seen_seq)
    total_ms = (time.perf_counter() - started) * 1000
    got = [m["client_msg_id"] for m in replayed]
    ok = sorted(got) == sorted(sent) and len(set(got)) == len(got)
    print(f"RECONNECT SYNC  (B offline, A sent {count}, B reconnects with last_seen_seq={seen_seq})")
    print(f"  received {len(got)} of {count}, duplicates: {len(got) - len(set(got))}")
    print(f"  login + replay until sync_complete: {total_ms:.1f} ms (replay part {replay_seconds * 1000:.1f} ms)")
    print("  RESULT:", "PASS" if ok else "FAIL")
    await a.close(); await b2.close()


async def test_scale(http, url, n, count):
    n -= n % 2                                                  # need pairs
    started = time.perf_counter()
    clients, logins = await make_clients(http, url, n, "sc")
    setup_s = time.perf_counter() - started
    print(f"SCALABILITY  ({n} clients, {n // 2} pairs, {count} messages per pair)")
    print(f"  {n} concurrent logins:  ", summary(logins), f"| setup took {setup_s:.1f} s")

    latencies = []

    async def run_pair(a, b):
        for _ in range(count):
            _, delivery_ms, _, _ = await send_text(a, b)
            latencies.append(delivery_ms)

    started = time.perf_counter()
    await asyncio.gather(*(run_pair(clients[i], clients[i + 1]) for i in range(0, n, 2)))
    elapsed = time.perf_counter() - started
    print("  delivery latency:        ", summary(latencies))
    print(f"  throughput: {len(latencies) / elapsed:.1f} messages/s delivered ({len(latencies)} in {elapsed:.1f} s)")
    await asyncio.gather(*(c.close() for c in clients))


async def test_group(http, url, count):
    """Time until EVERY other member has the message, for groups of 2, 3 and 4."""
    print(f"GROUP DELIVERY  ({count} messages per group size)")
    for size in (2, 3, 4):
        clients, _ = await make_clients(http, url, size, f"g{size}")
        owner, others = clients[0], clients[1:]
        await owner.send({"type": "create_group", "group_name": "bench"})
        group_id = (await owner.wait_for(lambda m: m["type"] == "group_created"))["group_id"]
        for member in others:
            await owner.send({"type": "add_group_member", "group_id": group_id,
                              "user_id": member.user_id})
            await owner.wait_for(lambda m: m["type"] == "member_added")

        times = []
        for _ in range(count):
            cid = str(uuid.uuid4())
            mine = lambda m: m["type"] == "new_message" and m["client_msg_id"] == cid
            started = time.perf_counter()
            await owner.send({"type": "send_message", "client_msg_id": cid,
                              "group_id": group_id, "message_text": "ping"})
            await asyncio.gather(*(c.wait_for(mine) for c in others))
            times.append((time.perf_counter() - started) * 1000)
        print(f"  group of {size}: ", summary(times))
        await asyncio.gather(*(c.close() for c in clients))


async def show_server_metrics(http, url):
    """Print the server's own view, from /metrics."""
    base = url.replace("ws://", "http://").replace("wss://", "https://").rsplit("/", 1)[0]
    try:
        async with http.get(base + "/metrics") as response:
            data = await response.json()
    except Exception as error:                                  # server may not expose /metrics
        print(f"\n(server /metrics not available: {error})")
        return
    print("\nSERVER METRICS (from /metrics)")
    for key in ("active_connections", "active_by_protocol", "received_per_sec",
                "delivered_per_sec", "totals", "timings"):
        print(f"  {key}: {data.get(key)}")


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("test", choices=["latency", "duplicate", "reconnect", "scale", "group", "all"])
    parser.add_argument("--protocol", choices=["ws", "sse"], default="ws")
    parser.add_argument("--url", default="ws://localhost:8000/ws")
    parser.add_argument("--count", type=int, default=50, help="messages (per pair for scale)")
    parser.add_argument("--n", type=int, default=10, help="clients for the scale test")
    args = parser.parse_args()
    global CLIENT_CLASS
    if args.protocol == "sse":
        CLIENT_CLASS = SseClient
    print(f"Protocol: {args.protocol}\n")

    async with aiohttp.ClientSession() as http:
        if args.test in ("duplicate", "all"):
            await test_duplicate(http, args.url); print()
        if args.test in ("reconnect", "all"):
            await test_reconnect(http, args.url, args.count if args.test == "reconnect" else 20); print()
        if args.test in ("latency", "all"):
            await test_latency(http, args.url, args.count); print()
        if args.test in ("scale", "all"):
            await test_scale(http, args.url, args.n, args.count if args.test == "scale" else 10); print()
        if args.test in ("group", "all"):
            await test_group(http, args.url, args.count); print()
        await show_server_metrics(http, args.url)


if __name__ == "__main__":
    asyncio.run(main())