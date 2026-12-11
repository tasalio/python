"""Tasalio for Python: errors, events, logs, traces and heartbeats.

    import tasalio
    tasalio.init()  # reads TASALIO_KEY
"""
from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import threading
from collections.abc import Callable, Mapping
from typing import Any, TypeVar

from ._client import SPEC, Client, Heartbeat, Logger
from ._logs import LoggingHandler
from ._scope import Scope, Span
from ._transport import VERSION

__version__ = VERSION
__all__ = [
    "SPEC",
    "VERSION",
    "Client",
    "Heartbeat",
    "LoggingHandler",
    "Scope",
    "Span",
    "add_breadcrumb",
    "capture_exception",
    "capture_message",
    "check_in",
    "close",
    "enter_scope",
    "flush",
    "get_client",
    "get_current_scope",
    "identify",
    "init",
    "logger",
    "monitor",
    "register",
    "reset",
    "scope_from_request",
    "serverless",
    "set_context",
    "set_tag",
    "set_tags",
    "set_traits",
    "set_user",
    "shutdown",
    "start_heartbeat",
    "start_span",
    "track",
    "unregister",
    "unset_traits",
    "with_heartbeat",
    "with_scope",
]

F = TypeVar("F", bound=Callable[..., Any])
_client: Client | None = None
_lock = threading.Lock()
_warned = False


def init(options: object = None, **kwargs: Any) -> Client:
    """Starts the SDK. Options come from keyword arguments, then TASALIO_* env vars. Never raises."""
    global _client
    with _lock:
        if _client is not None and not _client._closed:
            _client._say("warn", "init", "init was called again; the first client stays in use")
            return _client
        _client = Client(options, **kwargs)
        return _client


def get_client() -> Client | None:
    return _client


def _current() -> Client | None:
    global _warned
    if _client is None and not _warned:
        _warned = True
        logging.getLogger("tasalio").warning("tasalio: called before tasalio.init(); nothing is sent")
    return _client


def _ensure() -> Client:
    """The client framework adapters use: the one from init(), or one started from TASALIO_* env vars."""
    return _client if _client is not None and not _client._closed else init()


def capture_exception(error: object = None, context: object = None) -> str:
    c = _current()
    return c.capture_exception(error, context) if c else ""


def capture_message(message: object, level: object = None, context: object = None) -> str:
    c = _current()
    return c.capture_message(message, level, context) if c else ""


def track(name: object, properties: object = None, options: object = None) -> None:
    c = _current()
    if c:
        c.track(name, properties, options)


def identify(user_id: object, set: object = None, set_once: object = None, options: object = None) -> None:  # noqa: A002
    c = _current()
    if c:
        c.identify(user_id, set, set_once, options)


def set_traits(set: object = None, set_once: object = None) -> None:  # noqa: A002
    c = _current()
    if c:
        c.set_traits(set, set_once)


def unset_traits(keys: object) -> None:
    c = _current()
    if c:
        c.unset_traits(keys)


def set_user(user: object) -> None:
    c = _current()
    if c:
        c.set_user(user)


def reset() -> None:
    c = _current()
    if c:
        c.reset()


def set_tag(key: object, value: object) -> None:
    c = _current()
    if c:
        c.set_tag(key, value)


def set_tags(tags: object) -> None:
    c = _current()
    if c:
        c.set_tags(tags)


def set_context(name: object, value: object = None) -> None:
    c = _current()
    if c:
        c.set_context(name, value)


def register(properties: object) -> None:
    c = _current()
    if c:
        c.register(properties)


def unregister(key: object) -> None:
    c = _current()
    if c:
        c.unregister(key)


def add_breadcrumb(crumb: object) -> None:
    c = _current()
    if c:
        c.add_breadcrumb(crumb)


def get_current_scope() -> Scope | None:
    c = _current()
    return c.get_current_scope() if c else None


def with_scope(fn: Callable[[], Any]) -> Any:
    c = _current()
    return c.with_scope(fn) if c else fn() if callable(fn) else None


def enter_scope(fn: Callable[[], Any] | None = None) -> Any:
    c = _current()
    return c.enter_scope(fn) if c else fn() if callable(fn) else None


def scope_from_request(request: object) -> Scope | None:
    c = _current()
    return c.scope_from_request(request) if c else None


def start_span(name: str, fn: Callable[[], Any] | None = None, attributes: dict[str, Any] | None = None) -> Any:
    c = _current()
    if c:
        return c.start_span(name, fn, attributes)
    return fn() if callable(fn) else None


def check_in(handle: object, status: object = "ok", options: object = None, body: object = None, **extra: Any) -> None:
    c = _current()
    if c:
        c.check_in(handle, status, options, body, **extra)


def with_heartbeat(handle: str, fn: Callable[[], Any], options: object = None) -> Any:
    c = _current()
    return c.with_heartbeat(handle, fn, options) if c else fn() if callable(fn) else None


def start_heartbeat(handle: str, options: object = None) -> Heartbeat:
    c = _current()
    return c.start_heartbeat(handle, options) if c else Heartbeat(handle, 60.0)


def flush(timeout_ms: object = None) -> bool:
    return _client.flush(timeout_ms) if _client else True


def close(timeout_ms: object = None) -> bool:
    return _client.close(timeout_ms) if _client else True


shutdown = close


class monitor:  # noqa: N801
    """Heartbeat around a function or a block: @tasalio.monitor("nightly-sync", schedule="0 3 * * *") or with tasalio.monitor("nightly-sync").

    Keyword arguments are the monitor config, which creates or updates the heartbeat: name, schedule or
    interval_seconds, timezone and grace.
    """

    def __init__(self, handle: str, **config: Any) -> None:
        self.handle = handle
        self.options = {"monitor": config} if config else None
        self._runs: list[Any] = []

    def __call__(self, fn: F) -> F:
        if inspect.iscoroutinefunction(fn):
            @functools.wraps(fn)
            async def run_async(*args: Any, **kwargs: Any) -> Any:
                async def call() -> Any:
                    return await fn(*args, **kwargs)

                return await with_heartbeat(self.handle, call, self.options)

            return run_async  # type: ignore[return-value]

        @functools.wraps(fn)
        def run(*args: Any, **kwargs: Any) -> Any:
            return with_heartbeat(self.handle, lambda: fn(*args, **kwargs), self.options)

        return run  # type: ignore[return-value]

    def __enter__(self) -> monitor:
        c = _current()
        self._runs.append((c, c._run_start(self.handle, self.options)) if c else None)
        return self

    def __exit__(self, kind: object, error: BaseException | None, tb: object) -> None:
        started = self._runs.pop() if self._runs else None
        if started:
            started[0]._run_end(started[1], error)


def serverless(handler: F) -> F:
    """Wraps a Lambda-style handler: each call gets a fresh scope that continues the trace and identity of the event's
    headers, errors are captured, and what is queued is sent before it returns."""
    if inspect.iscoroutinefunction(handler):
        @functools.wraps(handler)
        async def run_async(*args: Any, **kwargs: Any) -> Any:
            async def call() -> Any:
                try:
                    return await handler(*args, **kwargs)
                except Exception as error:
                    capture_exception(error, {"handled": False, "mechanism": "uncaught"})
                    raise
                finally:
                    await asyncio.to_thread(flush)

            return await _in_scope(call, args)

        return run_async  # type: ignore[return-value]

    @functools.wraps(handler)
    def run(*args: Any, **kwargs: Any) -> Any:
        def call() -> Any:
            try:
                return handler(*args, **kwargs)
            except Exception as error:
                capture_exception(error, {"handled": False, "mechanism": "uncaught"})
                raise
            finally:
                flush()

        return _in_scope(call, args)

    return run  # type: ignore[return-value]


def _in_scope(fn: Callable[[], Any], args: tuple[Any, ...]) -> Any:
    c = _current()
    return c._run_in(fn, lambda: c._fresh(_event_headers(args[0] if args else None)), keep_span=False) if c else fn()


def _event_headers(event: object) -> dict[str, Any]:
    """An API Gateway, function URL or load balancer event's headers, with the cookies an HTTP API event keeps apart."""
    if not isinstance(event, Mapping):
        return {}
    headers: dict[str, Any] = {}
    for given in (event.get("headers"), event.get("multiValueHeaders")):
        if isinstance(given, Mapping):
            headers.update((str(name).lower(), value) for name, value in given.items())
    if isinstance(event.get("cookies"), list):
        headers["cookie"] = event["cookies"]
    return headers


class _Logger(Logger):
    def __init__(self) -> None:
        pass

    @property
    def _client(self) -> Any:  # type: ignore[override]
        return _current() or _Off()


class _Off:
    def _emit_log(self, *args: Any) -> None:
        pass


logger: Logger = _Logger()
