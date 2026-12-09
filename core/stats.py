"""
stats.py - shared counters and timings behind the /metrics page (Person 4).

Everything is updated from the server's event loop, so no locks are needed.
Other files call:
    stats.count(name, protocol=None, n=1)   -> add to a counter
    stats.observe(name, ms)                 -> record how long something took
The /metrics page only reads snapshot().
"""
import time
from collections import defaultdict, deque

from core import registry

RATE_WINDOW = 5                                    # seconds used for "per second" rates
RATE_COUNTERS = ("messages_received", "messages_delivered")

_start = time.time()
_totals = defaultdict(int)                          # counter name -> total
_by_protocol = defaultdict(lambda: defaultdict(int))  # protocol -> counter name -> total
_stamps = {name: deque() for name in RATE_COUNTERS}   # recent event times for the rates
_timings = defaultdict(lambda: deque(maxlen=500))     # timing name -> recent values (ms)


def count(name, protocol=None, n=1):
    """Add n to a counter, and to the per-protocol counter if a protocol is given."""
    _totals[name] += n
    if protocol is not None:
        _by_protocol[protocol][name] += n
    if name in _stamps:
        now = time.time()
        _stamps[name].extend([now] * n)


def observe(name, ms):
    """Record one duration in milliseconds (for example a database write)."""
    _timings[name].append(ms)


def _rate(name):
    """Events per second over the last RATE_WINDOW seconds."""
    now = time.time()
    stamps = _stamps[name]
    while stamps and now - stamps[0] > RATE_WINDOW:
        stamps.popleft()
    return round(len(stamps) / RATE_WINDOW, 2)


def _summary(values):
    """Average, 95th percentile and maximum of a list of durations."""
    if not values:
        return None
    ordered = sorted(values)
    return {
        "avg_ms": round(sum(ordered) / len(ordered), 2),
        "p95_ms": round(ordered[int(0.95 * (len(ordered) - 1))], 2),
        "max_ms": round(ordered[-1], 2),
        "samples": len(ordered),
    }


def snapshot():
    """Everything the /metrics page shows, as one dictionary."""
    connections = registry.get_all_connections()    # live data, straight from the registry

    active_by_protocol = defaultdict(int)
    backlog = 0
    for connection in connections:
        active_by_protocol[connection.protocol] += 1
        backlog += connection.outgoing_queue.qsize()

    return {
        "uptime_s": round(time.time() - _start),
        "active_connections": len(connections),
        "active_by_protocol": dict(active_by_protocol),
        "online_users": len({c.user_id for c in connections}),
        "received_per_sec": _rate("messages_received"),
        "delivered_per_sec": _rate("messages_delivered"),
        "outgoing_backlog": backlog,
        "totals": dict(_totals),
        "by_protocol": {p: dict(v) for p, v in _by_protocol.items()},
        "timings": {name: _summary(list(v)) for name, v in _timings.items()},
    }