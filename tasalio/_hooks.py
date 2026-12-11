"""Process-wide handlers, installed once and shared by every client that asked for them."""
from __future__ import annotations

import asyncio
import atexit
import contextvars
import functools
import http.client
import importlib.util
import logging
import os
import signal
import sys
import threading
import time
import weakref
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from ._client import Client, clients
from ._scope import merge_baggage
from ._transport import sending

_users: dict[str, weakref.WeakSet[Client]] = {}
_installed: set[str] = set()
_lock = threading.Lock()


def _users_of(name: str) -> list[Client]:
    return [c for c in list(_users.get(name, ())) if c._active and not c._closed]


def _join(name: str, client: Client, install: Callable[[], None]) -> Callable[[], None]:
    with _lock:
        _users.setdefault(name, weakref.WeakSet()).add(client)
        if name not in _installed:
            install()
            _installed.add(name)
    return lambda: _users[name].discard(client)


def _report(name: str, error: BaseException, mechanism: str = "uncaught", level: str | None = None) -> None:
    try:
        for client in _users_of(name):
            client._capture(error, None, {"mechanism": mechanism, "handled": False, **({"level": level} if level else {})})
    except Exception:
        pass


def excepthook(client: Client) -> Callable[[], None]:
    def install() -> None:
        previous = sys.excepthook

        def hook(kind: type[BaseException], error: BaseException, tb: Any) -> None:
            # Not in the REPL, where every typo would be sent. Exit flushes through atexit, so the traceback isn't held up.
            if not isinstance(error, KeyboardInterrupt) and not hasattr(sys, "ps1"):
                _report("excepthook", error, level="fatal")
            previous(kind, error, tb)

        sys.excepthook = hook

    return _join("excepthook", client, install)


def threads(client: Client) -> Callable[[], None]:
    """Errors that end a thread, and a copy of the starting code's scope for each thread and executor job."""

    def install() -> None:
        previous = threading.excepthook

        def hook(args: Any) -> None:
            if not issubclass(args.exc_type, SystemExit) and args.exc_value is not None:
                _report("threading", args.exc_value)
            previous(args)

        threading.excepthook = hook
        start = threading.Thread.start

        def start_with_scope(self: threading.Thread) -> None:
            try:
                carried = _carry()
                if any(scope is not None for _, scope, _ in carried):
                    run = self.run
                    self.run = lambda: _run_in(carried, run)  # type: ignore[method-assign]
            except Exception:
                pass
            start(self)

        threading.Thread.start = start_with_scope  # type: ignore[method-assign]
        submit = ThreadPoolExecutor.submit

        def submit_with_scope(self: ThreadPoolExecutor, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
            # Executor threads are reused, so every job gets its own context, even one queued outside a request.
            try:
                carried = _carry()
                if carried:
                    return submit(self, _run_in_copy, carried, functools.partial(fn, *args, **kwargs))
            except Exception:
                pass
            return submit(self, fn, *args, **kwargs)

        ThreadPoolExecutor.submit = submit_with_scope  # type: ignore[method-assign,assignment]

    return _join("threading", client, install)


def _carry() -> list[tuple[Client, Any, Any]]:
    return [(c, c._scope_var.get(), c._span_var.get()) for c in _users_of("threading")]


def _run_in_copy(carried: list[tuple[Client, Any, Any]], fn: Callable[[], Any]) -> Any:
    return contextvars.copy_context().run(_run_in, carried, fn)


def _run_in(carried: list[tuple[Client, Any, Any]], fn: Callable[[], Any]) -> Any:
    for client, scope, span in carried:
        client._scope_var.set(scope.copy() if scope is not None else None)
        client._span_var.set(span)
    return fn()


def asyncio_tasks(client: Client) -> Callable[[], None]:
    def install() -> None:
        _patch_loop(asyncio.BaseEventLoop)
        if importlib.util.find_spec("uvloop") is not None:
            import uvloop

            _patch_loop(uvloop.Loop)

    return _join("asyncio", client, install)


def _patch_loop(loop: Any) -> None:
    original = loop.default_exception_handler

    def handler(self: Any, context: dict[str, Any]) -> None:
        error = context.get("exception")
        if isinstance(error, Exception):
            _in_task_context(context, lambda: _report("asyncio", error))
        original(self, context)

    loop.default_exception_handler = handler


def _in_task_context(context: dict[str, Any], fn: Callable[[], None]) -> None:
    """A task's error belongs to the request that made the task, not to whatever collects the task (Task.get_context, 3.12+)."""
    get = getattr(context.get("task") or context.get("future"), "get_context", None)
    if get is not None:
        try:
            get().run(fn)
            return
        except RuntimeError:
            pass
    fn()


def unraisable(client: Client) -> Callable[[], None]:
    """Exceptions Python can only print, such as one raised in __del__."""

    def install() -> None:
        previous = sys.unraisablehook

        def hook(info: Any) -> None:
            if isinstance(info.exc_value, Exception) and info.exc_traceback is not None:
                _report("unraisable", info.exc_value)
            previous(info)

        sys.unraisablehook = hook

    return _join("unraisable", client, install)


def at_exit(client: Client) -> Callable[[], None]:
    def install() -> None:
        atexit.register(_close_all)

    return _join("atexit", client, install)


def _close_all() -> None:
    _within_one_deadline(_users_of("atexit"), lambda c, ms: c.close(ms))


def _within_one_deadline(users: list[Client], act: Callable[[Client, float], Any]) -> None:
    """Every client shares the longest shutdown_timeout_ms, so several of them never add up their waits."""
    deadline = time.monotonic() + max((c.options.shutdown_timeout_ms for c in users), default=0) / 1000
    for client in users:
        act(client, max(1.0, (deadline - time.monotonic()) * 1000))


def signals(client: Client) -> Callable[[], None] | None:
    """SIGTERM and SIGINT flush what is queued, then do what they would have done. Never over a handler of the app's own."""
    if not client.options.handle_signals or threading.current_thread() is not threading.main_thread():
        return None

    def install() -> None:
        for number in (signal.SIGTERM, signal.SIGINT):
            # Python's own SIGINT handler raises KeyboardInterrupt, and the exit that follows flushes through atexit.
            if signal.getsignal(number) is signal.SIG_DFL:
                signal.signal(number, _on_signal)

    return _join("signals", client, install)


def _on_signal(number: int, frame: Any) -> None:
    def finish(client: Client, ms: float) -> None:
        client._fail_runs()
        client.flush(ms)

    try:
        _within_one_deadline(_users_of("signals"), finish)
    except Exception:
        pass
    signal.signal(number, signal.SIG_DFL)
    signal.raise_signal(number)


def logs(client: Client) -> Callable[[], None]:
    """Every logger's records at log_level and above, whatever handlers dictConfig leaves, and loggers with propagate off."""
    from ._logs import LoggingHandler

    client._log_handler = LoggingHandler(logging.NOTSET, client)

    def install() -> None:
        original = logging.Logger.callHandlers

        def call_handlers(self: logging.Logger, record: logging.LogRecord) -> None:
            try:
                original(self, record)
            finally:
                try:
                    if not sending.get():
                        for c in _users_of("logging"):
                            c._log_handler.handle(record)
                except Exception:
                    pass

        logging.Logger.callHandlers = call_handlers  # type: ignore[method-assign]

    return _join("logging", client, install)


def outgoing(client: Client) -> Callable[[], None]:
    def install() -> None:
        _patch_http_client()
        if importlib.util.find_spec("httpx") is not None:
            _patch_httpx()

    return _join("http", client, install)


def otel(client: Client) -> Callable[[], None] | None:
    if "opentelemetry.trace" in sys.modules:
        from .otel import attach

        attach(client, create=False)
    return None


BUILTIN: dict[str, Callable[[Client], Callable[[], None] | None]] = {
    "excepthook": excepthook, "threading": threads, "asyncio": asyncio_tasks, "unraisable": unraisable, "atexit": at_exit,
    "logging": logs, "http": outgoing, "otel": otel, "signals": signals,
}


def _start(method: str, url: str) -> tuple[list[Any], dict[str, str]]:
    spans: list[Any] = []
    headers: dict[str, str] = {}
    for client in _users_of("http"):
        span, extra = client._outgoing_start(method, url)
        if span is not None:
            spans.append((client, span))
        for key, value in extra.items():
            headers.setdefault(key, value)
    return spans, headers


def _end(spans: list[Any], status: int | None, error: BaseException | None = None) -> None:
    for client, span in spans:
        try:
            client._outgoing_end(span, status, error)
        except Exception:
            pass


def _patch_http_client() -> None:
    connection = http.client.HTTPConnection
    putrequest, putheader, endheaders, getresponse = connection.putrequest, connection.putheader, connection.endheaders, connection.getresponse

    def patched_putrequest(self: http.client.HTTPConnection, method: str, url: str, *args: Any, **kwargs: Any) -> None:
        putrequest(self, method, url, *args, **kwargs)
        try:
            if url.startswith(("http://", "https://")):
                full = url
            else:
                # urllib3's HTTPS connection is no http.client.HTTPSConnection; its default port says what it speaks.
                default = self.default_port
                scheme = "https" if default == 443 else "http"
                tunnel = getattr(self, "_tunnel_host", None)
                host, port = (tunnel, getattr(self, "_tunnel_port", None)) if tunnel else (self.host, self.port)
                full = f"{scheme}://{host}{'' if port in (default, None) else f':{port}'}{url}"
            spans, headers = _start(method, full)
            self._tasalio_spans = spans  # type: ignore[attr-defined]
            # Added at endheaders, once the app's own headers are known.
            self._tasalio_headers = headers  # type: ignore[attr-defined]
            self._tasalio_baggage = []  # type: ignore[attr-defined]
        except Exception:
            pass

    def patched_putheader(self: http.client.HTTPConnection, header: str | bytes, *values: Any) -> None:
        pending = getattr(self, "_tasalio_headers", None)
        if pending:
            try:
                name = (header.decode("latin-1") if isinstance(header, bytes) else str(header)).lower()
                if name == "traceparent":
                    pending.pop("traceparent", None)
                elif name == "baggage" and "baggage" in pending:
                    self._tasalio_baggage.extend(v.decode("latin-1") if isinstance(v, bytes) else str(v) for v in values)  # type: ignore[attr-defined]
                    return
            except Exception:
                pass
        putheader(self, header, *values)

    def patched_endheaders(self: http.client.HTTPConnection, *args: Any, **kwargs: Any) -> None:
        pending = getattr(self, "_tasalio_headers", None)
        if pending:
            self._tasalio_headers = None  # type: ignore[attr-defined]
            if "baggage" in pending:
                pending["baggage"] = merge_baggage(",".join(self._tasalio_baggage), pending["baggage"])  # type: ignore[attr-defined]
            for key, value in pending.items():
                putheader(self, key, value)
        try:
            endheaders(self, *args, **kwargs)
        except BaseException as error:
            spans = getattr(self, "_tasalio_spans", None)
            if spans:
                self._tasalio_spans = None  # type: ignore[attr-defined]
                _end(spans, None, error)
            raise

    def patched_getresponse(self: http.client.HTTPConnection, *args: Any, **kwargs: Any) -> http.client.HTTPResponse:
        spans = getattr(self, "_tasalio_spans", None)
        if not spans:
            return getresponse(self, *args, **kwargs)
        self._tasalio_spans = None  # type: ignore[attr-defined]
        try:
            response = getresponse(self, *args, **kwargs)
        except BaseException as error:
            _end(spans, None, error)
            raise
        _end(spans, response.status)
        return response

    connection.putrequest = patched_putrequest  # type: ignore[method-assign]
    connection.putheader = patched_putheader  # type: ignore[method-assign]
    connection.endheaders = patched_endheaders  # type: ignore[method-assign]
    connection.getresponse = patched_getresponse  # type: ignore[method-assign]


def _patch_httpx() -> None:
    import httpx

    sync_send = httpx.HTTPTransport.handle_request
    async_send = httpx.AsyncHTTPTransport.handle_async_request

    def prepare(request: httpx.Request) -> list[Any]:
        try:
            spans, headers = _start(request.method, str(request.url))
            for key, value in headers.items():
                if key == "baggage":
                    request.headers[key] = merge_baggage(",".join(request.headers.get_list(key)), value)
                elif key not in request.headers:
                    request.headers[key] = value
            return spans
        except Exception:
            return []

    def handle_request(self: httpx.HTTPTransport, request: httpx.Request) -> httpx.Response:
        spans = prepare(request)
        try:
            response = sync_send(self, request)
        except BaseException as error:
            _end(spans, None, error)
            raise
        _end(spans, response.status_code)
        return response

    async def handle_async_request(self: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        spans = prepare(request)
        try:
            response = await async_send(self, request)
        except BaseException as error:
            _end(spans, None, error)
            raise
        _end(spans, response.status_code)
        return response

    httpx.HTTPTransport.handle_request = handle_request  # type: ignore[method-assign]
    httpx.AsyncHTTPTransport.handle_async_request = handle_async_request  # type: ignore[method-assign]


def _after_fork() -> None:
    """A lock held by another thread at fork stays held in the child, and the forking context's scope is the parent's."""
    global _lock
    _lock = threading.Lock()
    package = sys.modules.get("tasalio")
    if package is not None:
        package._lock = threading.Lock()  # type: ignore[attr-defined]
    for client in list(clients):
        client._scope_var.set(None)
        client._span_var.set(None)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)
