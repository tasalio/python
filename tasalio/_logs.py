from __future__ import annotations

import contextvars
import logging
from typing import TYPE_CHECKING, Any

from ._transport import sending

if TYPE_CHECKING:
    from ._client import Client

_STANDARD = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime", "taskName"}
_inside: contextvars.ContextVar[bool] = contextvars.ContextVar("tasalio_logging", default=False)


def level_name(levelno: int) -> str:
    if levelno >= logging.CRITICAL:
        return "fatal"
    if levelno >= logging.ERROR:
        return "error"
    if levelno >= logging.WARNING:
        return "warn"
    if levelno >= logging.INFO:
        return "info"
    return "debug" if levelno >= logging.DEBUG else "trace"


class LoggingHandler(logging.Handler):
    """Sends stdlib logging records to Tasalio as OTLP logs.

    A record at event_level or above that carries an exception (logger.exception) is also sent as an
    error, with mechanism "logger". The default "logging" integration already sends every logger's records
    at INFO and above; a record is sent once per client however many handlers see it.
    """

    def __init__(self, level: int = logging.NOTSET, client: Client | None = None, event_level: int = logging.ERROR) -> None:
        super().__init__(level)
        self._client = client
        self.event_level = event_level

    def emit(self, record: logging.LogRecord) -> None:
        if record.name == "tasalio" or record.name.startswith("tasalio.") or _inside.get() or sending.get():
            return
        token = _inside.set(True)
        try:
            client = self._client
            if client is None:
                from . import get_client

                client = get_client()
            seen = record.__dict__.setdefault("_tasalio_sent", set())
            if client is None or id(client) in seen:
                return
            seen.add(id(client))
            try:
                message = record.getMessage()
            except Exception:
                message = str(record.msg)
            attributes: dict[str, Any] = {k: v for k, v in vars(record).items() if k not in _STANDARD and not k.startswith("_")}
            attributes.update({
                "logger.name": record.name, "code.file.path": record.pathname,
                "code.line.number": record.lineno, "code.function.name": record.funcName,
            })
            error = record.exc_info[1] if record.exc_info else None
            level = level_name(record.levelno)
            if record.levelno >= logging.INFO:
                client.add_breadcrumb({"category": "log", "level": level, "message": message[:1024]})
            client._emit_log(level, message, attributes, error, record.levelno >= self.event_level, int(record.created * 1e9))
        except Exception:
            pass
        finally:
            _inside.reset(token)
