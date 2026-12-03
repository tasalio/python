"""Loguru: logger.add(tasalio.loguru.sink). Records at ERROR and above with an exception also become errors."""
from __future__ import annotations

from typing import Any

from ._logs import level_name

__all__ = ["sink"]


def sink(message: Any) -> None:
    from . import get_client

    client = get_client()
    if client is None:
        return
    try:
        record = message.record
        attributes = {**record["extra"], "logger.name": record["name"], "code.file.path": record["file"].path,
                      "code.line.number": record["line"], "code.function.name": record["function"]}
        exception = record["exception"]
        no = record["level"].no
        client._emit_log(level_name(no), record["message"], attributes, exception.value if exception else None,
                         no >= 40, int(record["time"].timestamp() * 1e9))
    except Exception:
        pass
