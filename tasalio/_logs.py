from __future__ import annotations

import contextvars
import logging
from typing import TYPE_CHECKING, Any

from ._client import LEVELS
from ._transport import sending

if TYPE_CHECKING:
    from ._client import Client

_STANDARD = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime", "taskName"}
_inside: contextvars.ContextVar[bool] = contextvars.ContextVar("tasalio_logging", default=False)


def severity(levelno: int) -> int:
    """OTel's number for a stdlib level, used when the level's name is not one the SDK knows."""
    return 21 if levelno >= logging.CRITICAL else 17 if levelno >= logging.ERROR else 13 if levelno >= logging.WARNING \
        else 9 if levelno >= logging.INFO else 5 if levelno >= logging.DEBUG else 1


class LoggingHandler(logging.Handler):
    """Sends stdlib logging records to Tasalio as OTLP logs.

    A record at event_level or above that carries an exception (logger.exception) is also sent as an
    error, with mechanism "logger". The default "logging" integration already sends every logger's records
    at log_level and above; a record is sent once per client however many handlers see it.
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
            if client is None:
                return
            level = record.levelname.lower()
            number = LEVELS.get(level) or severity(record.levelno)
            error = record.exc_info[1] if record.exc_info else None
            if number < client._log_floor and record.levelno < logging.INFO:
                return
            seen = record.__dict__.setdefault("_tasalio_sent", set())
            if id(client) in seen:
                return
            seen.add(id(client))
            try:
                message = record.getMessage()
            except Exception:
                message = str(record.msg)
            attributes: dict[str, Any] = {k: v for k, v in vars(record).items() if k not in _STANDARD and not k.startswith("_")}
            attributes.update({"code.file.path": record.pathname, "code.line.number": record.lineno, "code.function.name": record.funcName})
            if record.levelno >= logging.INFO:
                client.add_breadcrumb({"category": "log", "level": level, "message": message})
            client._emit_log(level, message, attributes, error, record.levelno >= self.event_level, int(record.created * 1e9), number, record.name)
        except Exception:
            pass
        finally:
            _inside.reset(token)
