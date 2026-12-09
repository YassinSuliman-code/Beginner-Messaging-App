"""Small shared helpers used by several core modules."""

from datetime import datetime, timezone


def to_utc_iso(value):
    """Convert a datetime into an unambiguous UTC ISO-8601 string ending in 'Z'."""

    if value is None:
        return None

    if value.tzinfo is None:
        # Naive datetime:
        value = value.replace(tzinfo=timezone.utc)
    else:
        # Aware datetime: convert to UTC in case it carries another offset.
        value = value.astimezone(timezone.utc)

    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")