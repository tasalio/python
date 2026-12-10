"""Loguru: logger.add(tasalio.loguru.sink). Records at ERROR and above with an exception also become errors."""
from __future__ import annotations

from typing import Any

from ._client import LEVELS
from ._logs import severity

__all__ = ["sink"]


def sink(message: Any) -> None:
    from . import get_client

    client = get_client()
    if client is None:
        return
    try:
        record = message.record
        attributes = {**record["extra"], "code.file.path": record["file"].path, "code.line.number": record["line"],
                      "code.function.name": record["function"]}
        exception = record["exception"]
        no = record["level"].no
        level = record["level"].name.lower()
        client._emit_log(level, record["message"], attributes, exception.value if exception else None, no >= 40,
                         int(record["time"].timestamp() * 1e9), LEVELS.get(level) or severity(no), record["name"])
    except Exception:
        pass
