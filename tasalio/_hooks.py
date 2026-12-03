"""Process-wide handlers, installed once and shared by every client that asked for them."""
from __future__ import annotations

import asyncio
import atexit
import http.client
import importlib.util
import logging
import os
import sys
import threading
import weakref
from collections.abc import Callable
from typing import Any

from ._client import Client, clients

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


def _crash(error: BaseException | None, flush: bool) -> None:
    if error is None or isinstance(error, KeyboardInterrupt):
        return
    for client in _users_of("excepthook"):
        client._capture(error, None, {"mechanism": "uncaught", "handled": False, "level": "fatal"})
        if flush:
            client.flush()


def excepthook(client: Client) -> Callable[[], None]:
    def install() -> None:
        previous = sys.excepthook

        def hook(kind: type[BaseException], error: BaseException, tb: Any) -> None:
            try:
                _crash(error, flush=True)
            finally:
                previous(kind, error, tb)

        sys.excepthook = hook

    return _join("excepthook", client, install)


def threads(client: Client) -> Callable[[], None]:
    def install() -> None:
        previous = threading.excepthook

        def hook(args: Any) -> None:
            try:
                if not issubclass(args.exc_type, SystemExit):
                    for c in _users_of("threading"):
                        c._capture(args.exc_value, None, {"mechanism": "uncaught", "handled": False})
            finally:
                previous(args)

        threading.excepthook = hook

    return _join("threading", client, install)


def asyncio_tasks(client: Client) -> Callable[[], None]:
    def install() -> None:
        original = asyncio.BaseEventLoop.default_exception_handler

        def handler(self: asyncio.BaseEventLoop, context: dict[str, Any]) -> None:
            try:
                error = context.get("exception")
                if isinstance(error, Exception):
                    for c in _users_of("asyncio"):
                        c._capture(error, None, {"mechanism": "uncaught", "handled": False})
            finally:
                original(self, context)

        asyncio.BaseEventLoop.default_exception_handler = handler  # type: ignore[method-assign]

    return _join("asyncio", client, install)


def at_exit(client: Client) -> Callable[[], None]:
    def install() -> None:
        atexit.register(lambda: [c.close() for c in _users_of("atexit")])

    return _join("atexit", client, install)


def logs(client: Client) -> Callable[[], None]:
    from ._logs import LoggingHandler

    handler = LoggingHandler(client=client)
    logging.getLogger().addHandler(handler)
    return lambda: logging.getLogger().removeHandler(handler)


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
    "excepthook": excepthook, "threading": threads, "asyncio": asyncio_tasks, "atexit": at_exit,
    "logging": logs, "http": outgoing, "otel": otel,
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
    putrequest, getresponse = connection.putrequest, connection.getresponse

    def patched_putrequest(self: http.client.HTTPConnection, method: str, url: str, *args: Any, **kwargs: Any) -> None:
        putrequest(self, method, url, *args, **kwargs)
        try:
            if url.startswith(("http://", "https://")):
                full = url
            else:
                scheme = "https" if isinstance(self, http.client.HTTPSConnection) else "http"
                default = 443 if scheme == "https" else 80
                full = f"{scheme}://{self.host}{'' if self.port == default else f':{self.port}'}{url}"
            spans, headers = _start(method, full)
            self._tasalio_spans = spans  # type: ignore[attr-defined]
            for key, value in headers.items():
                self.putheader(key, value)
        except Exception:
            pass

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
    connection.getresponse = patched_getresponse  # type: ignore[method-assign]


def _patch_httpx() -> None:
    import httpx

    sync_send = httpx.HTTPTransport.handle_request
    async_send = httpx.AsyncHTTPTransport.handle_async_request

    def prepare(request: httpx.Request) -> list[Any]:
        try:
            spans, headers = _start(request.method, str(request.url))
            for key, value in headers.items():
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
    for client in list(clients):
        try:
            client._after_fork()
        except Exception:
            pass


os.register_at_fork(after_in_child=_after_fork)
