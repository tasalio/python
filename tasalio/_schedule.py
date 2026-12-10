"""What the scheduler hooks share (spec section 11): a job's handle, and its schedule as the server reads one."""
from __future__ import annotations

import re
from collections.abc import Collection

MINUTE = 60
_OTHER = re.compile("[^a-z0-9_-]+")
# minute, hour, day of month, month, day of week with 0 for Sunday
_FIELDS = (range(60), range(24), range(1, 32), range(1, 13), range(7))


def handle(name: str) -> str:
    """A job's name as a heartbeat handle: lowercased, each run of other characters one "-", at most 64."""
    return _OTHER.sub("-", name.lower())[:64]


def cron(*fields: Collection[int]) -> str:
    """The values each of the five fields allows, as a cron expression made of numbers only: every scheduler names
    weekdays and months its own way."""
    return " ".join(_field(set(values), full) for values, full in zip(fields, _FIELDS, strict=True))


def _field(values: set[int], full: range) -> str:
    # A step only where it reads better than the list: "0,6" says weekend, "*/6" does not.
    for step in range(1, len(full) if len(values) > 2 else 0):
        if values == set(full[::step]):
            return "*" if step == 1 else f"*/{step}"
    return ",".join(map(str, sorted(values)))
