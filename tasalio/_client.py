from __future__ import annotations

import contextvars
import inspect
import json
import logging
import os
import platform
import random
import re
import secrets
import sys
import threading
import time
import traceback
import urllib.parse
import uuid
import weakref
from collections.abc import Callable, Mapping
from typing import Any

from . import _errors
from ._normalize import MAX_PROPERTIES, Normalizer, dumps, fnv1a, label, parse_traits, reduce_path, reduce_url, request_headers, truncate, valid_id
from ._options import Options, parse
from ._scope import (
    CLIENT,
    INTERNAL,
    MAX_SPANS_PER_TRACE,
    SERVER,
    Scope,
    Span,
    TraceState,
    baggage,
    guarded,
    header,
    iso_now,
    parse_identity,
    parse_traceparent,
)
from ._transport import ERRORS, EVENTS, LOGS, MAX_PINGS, SPANS, USER_AGENT, VERSION, Dispatcher, Entry, HttpTransport, Stream, otlp_attributes, sending

SPEC = "1.4.0"
LEVELS = {"trace": 1, "debug": 5, "info": 9, "warn": 13, "error": 17, "fatal": 21}
ERROR_LEVELS = ("fatal", "error", "warning", "info")
IDENTITY_ATTRIBUTES = frozenset(("user.id", "device.id", "session.id"))

clients: weakref.WeakSet[Client] = weakref.WeakSet()


class Unit:
    """One request, job or task: a fresh scope and its root span, made current until finish()."""

    def __init__(self, client: Client, scope: Scope, span: Span, method: str | None) -> None:
        self.client = client
        self.scope = scope
        self.span = span
        self.method = method
        self.status: int | None = None
        self.route: str | None = None
        self._tokens = (client._scope_var.set(scope), client._span_var.set(span))
        self._annotate()

    def _annotate(self) -> None:
        if self.client._otel_tracer is not None:
            from .otel import annotate

            annotate(self.client)

    def set_route(self, route: str | None) -> None:
        if route:
            self.route = route
            self.scope.route = route
            self.span.attributes["http.route"] = self.span.attributes["url.path"] = route
            self.span.name = f"{self.method} {route}" if self.method else route

    def finish(self, error: BaseException | None = None) -> None:
        try:
            self._annotate()
            if self.status is not None:
                self.span.attributes["http.response.status_code"] = self.status
                if self.status >= 500:
                    self.span.error = f"HTTP {self.status}"
            if error is not None:
                self.span.error = _errors.describe(error)
            self.span.end()
        finally:
            self.client._leave(self._tokens)


class _SpanContext:
    def __init__(self, client: Client, name: str, kind: int, attributes: object) -> None:
        self.client = client
        self.name = name
        self.kind = kind
        self.attributes = attributes if isinstance(attributes, dict) else {}
        self.span: Span | None = None
        self.token: contextvars.Token[Span | None] | None = None
        self.otel: Any = None

    def __enter__(self) -> Any:
        try:
            if self.client._otel_tracer is not None:
                self.otel = self.client._otel_tracer.start_as_current_span(self.name, attributes=self.attributes)
                return self.otel.__enter__()
            self.span = self.client._new_span(self.name, self.kind, self.client._scope(), self.client._span_var.get(), self.attributes)
            self.token = self.client._span_var.set(self.span)
        except Exception as error:
            self.client._say("warn", "span", f"start_span failed inside the SDK: {error!r}")
        return self.span

    def __exit__(self, kind: object, error: BaseException | None, tb: object) -> None:
        try:
            if self.otel is not None:
                self.otel.__exit__(kind, error, tb)
            if self.span is not None:
                if error is not None:
                    self.span.error = _errors.describe(error)
                self.span.end()
            if self.token is not None:
                self.client._span_var.reset(self.token)
        except Exception:
            pass

    async def __aenter__(self) -> Any:
        return self.__enter__()

    async def __aexit__(self, kind: object, error: BaseException | None, tb: object) -> None:
        self.__exit__(kind, error, tb)


class Logger:
    """client.logger.info("message", {"key": "value"}): a log record sent to /v1/logs."""

    def __init__(self, client: Client) -> None:
        self._client = client

    def trace(self, message: object, attributes: object = None) -> None:
        self._client._emit_log("trace", message, attributes)

    def debug(self, message: object, attributes: object = None) -> None:
        self._client._emit_log("debug", message, attributes)

    def info(self, message: object, attributes: object = None) -> None:
        self._client._emit_log("info", message, attributes)

    def warn(self, message: object, attributes: object = None) -> None:
        self._client._emit_log("warn", message, attributes)

    warning = warn

    def error(self, message: object, attributes: object = None) -> None:
        self._client._emit_log("error", message, attributes)

    def fatal(self, message: object, attributes: object = None) -> None:
        self._client._emit_log("fatal", message, attributes)


class Client:
    def __init__(self, options: object = None, **kwargs: Any) -> None:
        self.options = Options()
        self.logger = Logger(self)
        self._active = False
        self._closed = False
        # python -m tasalio test sets it: its own signals are sent whatever the sample rates are.
        self._unsampled = False
        self._close_result: bool | None = None
        self._close_lock = threading.Lock()
        self._sender_lock = threading.RLock()
        self._wake: threading.Event | None = None
        self._thread: threading.Thread | None = None
        self._pid = os.getpid()
        self._said: dict[str, float] = {}
        self._log: Any = logging.getLogger("tasalio")
        self._norm = Normalizer()
        self._attr_norm = Normalizer(max_string=4096, keep=IDENTITY_ATTRIBUTES)
        self._scope_var: contextvars.ContextVar[Scope | None] = contextvars.ContextVar(f"tasalio_scope_{id(self)}", default=None)
        self._span_var: contextvars.ContextVar[Span | None] = contextvars.ContextVar(f"tasalio_span_{id(self)}", default=None)
        self._root = Scope(self)
        self._recent: dict[tuple[Any, ...], float] = {}
        self._teardowns: list[Callable[[], None]] = []
        self.integrations: set[str] = set()
        self._otel_tracer: Any = None
        self._log_handler: Any = None
        self._config_loaded = threading.Event()
        self._config_expires = 0.0
        self._next_report = 0.0
        try:
            self._setup(options, kwargs)
        except Exception as error:
            self._active = False
            self._say("error", "init", f"init failed inside the SDK, which stays off: {error!r}")

    def _setup(self, options: object, kwargs: dict[str, Any]) -> None:
        raw: object = options
        if kwargs:
            raw = {**(dict(options) if isinstance(options, Mapping) else {}), **kwargs}
        opts, self._explicit, problems = parse(raw)
        self.options = opts
        if opts.logger is not None:
            self._log = opts.logger
        elif opts.debug and not self._log.handlers:
            self._log.addHandler(logging.StreamHandler())
            self._log.setLevel(logging.DEBUG)
        self._norm = Normalizer(opts.redacted_keys)
        # "session" is a sensitive word, but a span's own session.id is what links it to its session.
        self._attr_norm = Normalizer(opts.redacted_keys, max_string=4096, keep=IDENTITY_ATTRIBUTES)
        for problem in problems:
            self._say("warn", problem, problem)
        if not opts.enabled:
            return
        key = opts.key
        if not key:
            self._say("error", "key", "no key: set TASALIO_KEY (or key=) to the project's secret key tsl_sk_...; nothing is sent")
            return
        self.products = {"errors": opts.errors, "events": opts.events, "logs": opts.logs, "traces": opts.traces}
        if key.startswith("tsl_pk_") and (opts.logs or opts.traces):
            self._say("warn", "public_key", "the public key tsl_pk_ sends errors and events only; logs and traces need the secret key tsl_sk_ and stay off")
            self.products["logs"] = self.products["traces"] = False
        self.rates = {"errors": opts.error_sample_rate, "events": opts.event_sample_rate, "traces": opts.traces_sample_rate}
        self.service = opts.service or os.environ.get("OTEL_SERVICE_NAME") or os.path.basename(os.getcwd()) or "python"
        context: dict[str, Any] = {
            "$lib": "tasalio-python", "$lib_version": VERSION, "$spec": SPEC, "environment": opts.environment,
            "$runtime": "python", "$runtime_version": platform.python_version(),
        }
        if opts.release:
            context["release"] = opts.release
        self._context_size = len(context)
        resource = {
            "service.name": self.service, "service.version": opts.release, "deployment.environment.name": opts.environment,
            "telemetry.sdk.name": "tasalio-python", "telemetry.sdk.version": VERSION, "telemetry.sdk.language": "python",
        }
        self._dispatcher = Dispatcher(
            opts.host, key, opts.transport or HttpTransport(opts.host, opts.ca_certs, self._say), self._say, opts.max_queue_size,
            opts.flush_at, opts.request_timeout_ms / 1000, context, resource, self._notify,
        )
        self._targets = opts.trace_propagation_targets
        initial = opts.initial_scope or {}
        self._root.user_id = valid_id(initial.get("user_id"))
        self._root.device_id = valid_id(initial.get("device_id"))
        self._apply_defaults(self._root)
        self._active = True
        clients.add(self)
        from . import _hooks

        names = list(_hooks.BUILTIN) if opts.default_integrations else []
        for name in names:
            if name not in opts.disabled_integrations:
                self._install(name, _hooks.BUILTIN[name])
        for integration in opts.integrations:
            self._install(getattr(integration, "name", None), getattr(integration, "setup", None))
        _check_uwsgi(self._say)
        self._ensure_sender()

    def _apply_defaults(self, scope: Scope) -> None:
        initial = self.options.initial_scope or {}
        scope.set_tags(initial.get("tags") or {})
        if isinstance(initial.get("context"), Mapping):
            scope.set_context(initial["context"])

    def _install(self, name: object, setup: object) -> None:
        if not isinstance(name, str) or not callable(setup):
            self._say("warn", "integration", "an integration needs a name and a setup(client) method; skipped")
            return
        if name in self.integrations:
            self._say("debug", f"integration:{name}", f"integration {name} was added twice; the second is ignored")
            return
        try:
            teardown = setup(self)
        except Exception as error:
            self._say("warn", f"integration:{name}", f"integration {name} could not be set up and is skipped: {error!r}")
            return
        self.integrations.add(name)
        if callable(teardown):
            self._teardowns.append(teardown)

    def _say(self, level: str, cause: str, message: str) -> None:
        try:
            if level == "debug":
                if self.options.debug:
                    self._log.debug("tasalio: " + message)
                return
            now = time.monotonic()
            if now - self._said.get(cause, -1e9) < 60:
                return
            self._said[cause] = now
            (self._log.error if level == "error" else self._log.warning)("tasalio: " + message)
        except Exception:
            pass

    def _count(self, reason: str, category: str) -> None:
        self._dispatcher.count(reason, category)
        self._say("debug", f"drop:{reason}:{category}", f"dropped one {category} ({reason})")

    def _dumps_value(self, value: object) -> str:
        try:
            return dumps(self._norm.value(value))
        except Exception:
            return "[Unreadable]"

    # sender

    def _notify(self) -> None:
        wake = self._wake
        if wake is not None:
            wake.set()

    def _check_fork(self) -> None:
        # Locks are made again on first use in the child, not in a fork hook: a gevent worker patches
        # threading after the fork, and a native lock or Event there would block every greenlet.
        if os.getpid() != self._pid:
            self._pid = os.getpid()
            self._sender_lock = threading.RLock()
            self._close_lock = threading.Lock()
            self._wake = None
            self._thread = None
            if self._active:
                self._dispatcher.reset()

    def _ensure_sender(self) -> None:
        self._check_fork()
        thread = self._thread
        if (thread is not None and thread.is_alive()) or self._closed or sys.is_finalizing():
            return
        with self._sender_lock:
            if self._thread is None or not self._thread.is_alive():
                self._wake = self._wake or threading.Event()
                thread = threading.Thread(target=self._run, args=(self._wake,), name="tasalio-sender", daemon=True)
                try:
                    thread.start()
                except RuntimeError as error:
                    self._say("debug", "sender", f"the sender could not start ({error}); what is queued goes at flush or close")
                    return
                self._thread = thread

    def _run(self, wake: threading.Event) -> None:
        while not self._closed:
            try:
                if time.monotonic() >= self._config_expires:
                    self._load_config()
                wake.wait(self.options.flush_interval_ms / 1000)
                wake.clear()
                if self._closed or os.getpid() != self._pid:
                    return
                d = self._dispatcher
                now = time.monotonic()
                if d.pending() or (d.reports and now >= self._next_report):
                    self._next_report = now + 60
                    d.drain(now + self.options.shutdown_timeout_ms / 1000)
            except Exception as error:
                self._say("warn", "sender", f"the sender hit an internal error and keeps going: {error!r}")
                time.sleep(1)

    def _load_config(self) -> None:
        self._config_expires = time.monotonic() + 300
        try:
            d = self._dispatcher
            token = sending.set(True)
            try:
                status, headers, raw = d.transport("GET", d.host + "/v1/config", b"", {"Authorization": f"Bearer {d.key}", "User-Agent": USER_AGENT},
                                                   d.request_timeout)
            finally:
                sending.reset(token)
            body = json.loads(raw) if 200 <= int(status) < 300 and raw else None
            if isinstance(body, dict):
                self._apply_config(body)
                age = re.search(r"max-age=(\d+)", str({k.lower(): v for k, v in headers.items()}.get("cache-control", "")))
                self._config_expires = time.monotonic() + max(60, int(age.group(1)) if age else 300)
            else:
                self._say("debug", "config", f"/v1/config answered {status}; using local options")
        except Exception as error:
            self._say("debug", "config", f"/v1/config failed ({error!r}); using local options")
        finally:
            self._config_loaded.set()

    def _apply_config(self, body: dict[str, Any]) -> None:
        minimum = body.get("min_sdk_version")
        minimum = minimum.get("tasalio-python") if isinstance(minimum, dict) else None
        if isinstance(minimum, str) and _version(VERSION) < _version(minimum):
            self._say("warn", "min_sdk_version", f"the server needs tasalio {minimum} or later; this is {VERSION}, so nothing is sent. Upgrade the package")
            self._turn_off()
            return
        if body.get("enabled") is False:
            self._turn_off()
            return
        services = body.get("services")
        if isinstance(services, dict):
            for product, stream in (("errors", ERRORS), ("events", EVENTS), ("logs", LOGS), ("traces", SPANS)):
                if services.get(product) is False:
                    self.products[product] = False
                    self._dispatcher.off.add(stream)
        for product, name in (("errors", "error_sample_rate"), ("events", "event_sample_rate"), ("traces", "traces_sample_rate")):
            value = body.get(name)
            if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 1:
                self.rates[product] = min(self.rates[product], value) if name in self._explicit else float(value)

    def _turn_off(self) -> None:
        self._active = False
        self._dispatcher.abandon("event_processor")

    # scopes

    def _scope(self) -> Scope:
        return self._scope_var.get() or self._root

    @guarded()
    def get_current_scope(self) -> Scope:
        """The scope calls in this context write to: the unit of work's, or the process-wide one."""
        return self._scope()

    @guarded()
    def set_user(self, user: object) -> None:
        self._scope().set_user(user)

    @guarded()
    def set_tag(self, key: object, value: object) -> None:
        self._scope().set_tag(key, value)

    @guarded()
    def set_tags(self, tags: object) -> None:
        self._scope().set_tags(tags)

    @guarded()
    def set_context(self, name: object, value: object = None) -> None:
        self._scope().set_context(name, value)

    @guarded()
    def register(self, properties: object) -> None:
        self._scope().register(properties)

    @guarded()
    def unregister(self, key: object) -> None:
        self._scope().unregister(key)

    @guarded()
    def add_breadcrumb(self, crumb: object) -> None:
        self._scope().add_breadcrumb(crumb)

    @guarded()
    def reset(self) -> None:
        """Clears the active scope, registered properties included. Not a flush."""
        scope = self._scope()
        scope.clear()
        self._apply_defaults(scope)

    def with_scope(self, fn: Callable[[], Any]) -> Any:
        """Runs fn in a copy of the current scope and returns what it returns."""
        return self._run_in(fn, lambda: self._scope().copy(), keep_span=True)

    def enter_scope(self, fn: Callable[[], Any] | None = None) -> Any:
        """A fresh scope, carrying only what was set for the whole process: for fn, or from here on."""
        if fn is None:
            try:
                self._scope_var.set(self._fresh({}))
                self._span_var.set(None)
            except Exception as error:
                self._say("warn", "enter_scope", f"enter_scope failed inside the SDK: {error!r}")
            return None
        return self._run_in(fn, lambda: self._fresh({}), keep_span=False)

    def _run_in(self, fn: object, make: Callable[[], Scope], keep_span: bool) -> Any:
        if not callable(fn):
            self._say("warn", "with_scope", "with_scope and enter_scope need a callable; nothing was run")
            return None
        try:
            scope = make()
        except Exception as error:
            self._say("warn", "with_scope", f"could not make a scope ({error!r}); running without one")
            return fn()
        if inspect.iscoroutinefunction(fn):
            async def run_async() -> Any:
                tokens = self._enter(scope, keep_span)
                try:
                    return await fn()
                finally:
                    self._leave(tokens)

            return run_async()
        tokens = self._enter(scope, keep_span)
        try:
            return fn()
        finally:
            self._leave(tokens)

    def _enter(self, scope: Scope, keep_span: bool) -> tuple[Any, Any]:
        return self._scope_var.set(scope), None if keep_span else self._span_var.set(None)

    def _leave(self, tokens: tuple[Any, Any]) -> None:
        for var, token in ((self._scope_var, tokens[0]), (self._span_var, tokens[1])):
            if token is not None:
                try:
                    var.reset(token)
                except ValueError:
                    var.set(None)

    @guarded()
    def scope_from_request(self, request: object) -> Scope | None:
        """A fresh scope from a request's traceparent, baggage and tsl_did/tsl_ses cookies, made current."""
        headers: object = request
        if isinstance(request, Mapping) and "headers" in request:
            headers = request["headers"]
        elif not isinstance(request, Mapping):
            headers = getattr(request, "headers", None)
        if not isinstance(headers, Mapping):
            self._say("warn", "scope_from_request", "scope_from_request needs a request with headers")
            return None
        scope = self._fresh(headers)
        self._scope_var.set(scope)
        self._span_var.set(None)
        return scope

    def _fresh(self, headers: object) -> Scope:
        scope = self._root.copy(fresh=True)
        device, session, problems = parse_identity(headers)
        for problem in problems:
            self._say("warn", "baggage", problem)
        scope.device_id, scope.session_id = device, session
        parent = parse_traceparent(header(headers, "traceparent"))
        if parent:
            scope.trace_id, scope.parent_span_id, scope.sampled = parent
        else:
            scope.trace_id = secrets.token_hex(16)
        scope.span_id = secrets.token_hex(8)
        return scope

    def _begin(self, headers: object, name: str, kind: int, attributes: dict[str, Any] | None = None,
               request: dict[str, Any] | None = None, method: str | None = None) -> Unit:
        """Start a unit of work (a request, job or task). Framework adapters call this; finish() ends it."""
        scope = self._fresh(headers)
        scope.request = request
        span = self._new_span(name, kind, scope, None, attributes)
        scope.span_id = span.span_id
        return Unit(self, scope, span, method)

    def _begin_request(self, headers: Mapping[str, str], method: str, scheme: str, host: str, path: str) -> Unit:
        """An incoming request's unit: section 19 decides which headers and how much of the path leave."""
        path = reduce_path(path)
        attributes = {"http.request.method": method, "url.path": path, "server.address": host.split(":")[0]}
        request = {"method": method, "url": truncate(f"{scheme}://{host}{path}", 1024),
                   "headers": request_headers(headers, self.options.send_default_pii, self.options.redacted_keys)}
        return self._begin(headers, method, SERVER, attributes, request, method)

    # tracing

    def _new_span(self, name: str, kind: int, scope: Scope, parent: Span | None, attributes: object) -> Span:
        if parent is not None:
            trace_id, parent_id, state, recording = parent.trace_id, parent.span_id, parent.state, parent.recording
        else:
            state = TraceState()
            if scope is self._root or scope.trace_id is None:
                trace_id, parent_id, sampled = secrets.token_hex(16), None, None
            else:
                trace_id, parent_id, sampled = scope.trace_id, scope.parent_span_id, scope.sampled
            if sampled is None:
                sampled = self._unsampled or fnv1a(trace_id) < self.rates["traces"] if self._active else False
                if scope is not self._root:
                    scope.sampled = sampled
            recording = sampled and self._active and self.products["traces"] and self._otel_tracer is None
        if recording:
            if state.count >= MAX_SPANS_PER_TRACE:
                recording = False
                self._count("queue_overflow", "span")
            else:
                state.count += 1
        return Span(self, truncate(name, 1024), kind, trace_id, parent_id, recording, state, scope,
                    attributes if isinstance(attributes, dict) else None)

    def start_span(self, name: str, fn: Callable[[], Any] | None = None, attributes: dict[str, Any] | None = None) -> Any:
        """A span around fn, returning fn's value; without fn, a context manager yielding the span."""
        span = _SpanContext(self, name if isinstance(name, str) and name else "span", INTERNAL, attributes)
        if fn is None:
            return span
        if not callable(fn):
            self._say("warn", "start_span", "start_span needs a callable; nothing was run")
            return None
        if inspect.iscoroutinefunction(fn):
            async def run_async() -> Any:
                with span:
                    return await fn()

            return run_async()
        with span:
            return fn()

    def _end_span(self, span: Span) -> None:
        if not span.recording or not self._active:
            return
        attributes = self._attr_norm.props(span.attributes)
        scope = span.scope
        attributes.update(self._identity_attributes(scope))
        readable: dict[str, Any] = {
            "name": span.name, "trace_id": span.trace_id, "span_id": span.span_id, "parent_span_id": span.parent_id,
            "kind": span.kind, "start_time_unix_nano": span.start_ns, "end_time_unix_nano": span.end_ns,
            "attributes": attributes, "error": span.error,
        }
        hook = self.options.before_send_span
        if hook is not None:
            result = self._hook(hook, readable, "span")
            if result is None:
                return
            readable = result
        otlp: dict[str, Any] = {
            "traceId": readable["trace_id"], "spanId": readable["span_id"], "name": readable["name"], "kind": readable["kind"],
            "startTimeUnixNano": str(readable["start_time_unix_nano"]), "endTimeUnixNano": str(readable["end_time_unix_nano"]),
            "attributes": otlp_attributes(readable["attributes"]),
            "status": {"code": 2, "message": readable["error"]} if readable.get("error") else {"code": 0},
        }
        if readable.get("parent_span_id"):
            otlp["parentSpanId"] = readable["parent_span_id"]
        self._enqueue(SPANS, "span", otlp)

    def _identity_attributes(self, scope: Scope) -> dict[str, str]:
        out = {}
        for key, value in (("user.id", scope.user()), ("device.id", scope.device_id), ("session.id", scope.session_id)):
            if value:
                out[key] = value
        return out

    def _trace_ids(self, scope: Scope) -> tuple[str | None, str | None]:
        if self._otel_tracer is not None:
            from .otel import current_ids

            ids = current_ids()
            if ids:
                return ids
        span = self._span_var.get()
        if span is not None:
            return span.trace_id, span.span_id
        if scope is not self._root and scope.trace_id:
            return scope.trace_id, scope.span_id
        return None, None

    def _outgoing_start(self, method: str, url: str) -> tuple[Span | None, dict[str, str]]:
        if not self._active or self._otel_tracer is not None or sending.get():
            return None, {}
        scope, parent = self._scope_var.get(), self._span_var.get()
        if scope is None and parent is None:
            return None, {}
        scope = scope or self._root
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname or ""
        span = self._new_span(method, CLIENT, scope, parent, {
            "http.request.method": method, "url.full": reduce_url(url),
            "server.address": host,
        })
        headers: dict[str, str] = {}
        if any(t.search(url) if isinstance(t, re.Pattern) else isinstance(t, str) and (t == host or host.endswith("." + t))
               for t in self._targets):
            headers["traceparent"] = span.traceparent()
            identity = baggage(scope)
            if identity:
                headers["baggage"] = identity
        return span, headers

    def _outgoing_end(self, span: Span, status: int | None, error: BaseException | None = None) -> None:
        if status is not None:
            span.attributes["http.response.status_code"] = status
            if status >= 500:
                span.error = f"HTTP {status}"
        if error is not None:
            span.error = _errors.describe(error)
        span.scope.add_breadcrumb({"category": "http", "data": {
            "method": span.name, "url": span.attributes.get("url.full"), "status_code": status}})
        span.end()

    # capture

    def _identity(self, scope: Scope, opts: Mapping[str, Any]) -> tuple[str | None, str | None, str | None, bool]:
        user, device, session = scope.user(), scope.device_id, scope.session_id
        for key in ("user_id", "device_id", "session_id"):
            if opts.get(key) is None:
                continue
            value = valid_id(opts[key]) if key != "session_id" else (opts[key] if isinstance(opts[key], str) and opts[key] else None)
            if value is None:
                self._say("warn", f"invalid:{key}", f"refused an invalid {key}: {truncate(label(opts[key]), 60)}")
                return None, None, None, False
            if key == "user_id":
                user = value
            elif key == "device_id":
                device = value
            else:
                session = value
        return user, device, session, True

    @guarded("")
    def capture_exception(self, error: object = None, context: object = None) -> str:
        """Sends an exception (the one being handled when none is given). Returns its event id, or ""."""
        if error is None:
            error = sys.exc_info()[1]
        if not isinstance(error, BaseException):
            self._say("warn", "capture_exception", "capture_exception needs an exception; nothing was sent")
            return ""
        return self._capture(error, None, context)

    @guarded("")
    def capture_message(self, message: object, level: object = None, context: object = None) -> str:
        """Sends a message as an error. Returns its event id, or ""."""
        if isinstance(level, Mapping) and context is None:
            level, context = None, level
        if not isinstance(message, str) or not message:
            self._say("warn", "capture_message", "capture_message needs a non-empty string; nothing was sent")
            return ""
        return self._capture(None, message, context, level)

    def _capture(self, error: BaseException | None, message: str | None, context: object, level: object = None) -> str:
        if not self._active or self._closed or not self.products["errors"]:
            if self._closed:
                self._say("debug", "closed", "an error was captured after close() and dropped")
            return ""
        opts: Mapping[str, Any] = context if isinstance(context, Mapping) else {}
        if error is not None:
            if getattr(error, "__tasalio_seen__", False):
                return ""
            try:
                error.__tasalio_seen__ = True  # type: ignore[attr-defined]
            except Exception:
                pass
        scope = self._scope()
        user, device, session, ok = self._identity(scope, opts)
        if error is not None:
            chain = _errors.exceptions(error)
        else:
            chain = [{"type": "Message", "value": truncate(message or "", 8192), "stack": _errors.frames_here()}]
        kind, text = chain[0]["type"], chain[0]["value"]
        if any(n in text for n in _errors.NOISE) or self._ignored(error, kind, text):
            self._count("event_processor", "error")
            return ""
        top = chain[0]["stack"][-1] if chain[0]["stack"] else {}
        shape = (kind, text, top.get("file"), top.get("line"), user, device)
        now = time.monotonic()
        if self._recent.get(shape, 0.0) > now:
            self._count("deduplicated", "error")
            return ""
        if len(self._recent) > 1000:
            self._recent = {k: v for k, v in self._recent.items() if v > now}
        self._recent[shape] = now + 1.0
        level = level if level in ERROR_LEVELS else opts.get("level")
        context_block = dict(scope.context)
        if opts.get("context") is not None:
            context_block.update(self._norm.props(opts["context"]))
        route = scope.current_route()
        if route:
            context_block["$route"] = route
        if error is not None and _errors.notes(error):
            context_block["notes"] = _errors.notes(error)
        tags = dict(scope.tags)
        if isinstance(opts.get("tags"), Mapping):
            extra = Scope(self)
            extra.set_tags(opts["tags"])
            tags.update(extra.tags)
        mechanism = opts.get("mechanism") if isinstance(opts.get("mechanism"), str) else "manual"
        trace_id, span_id = self._trace_ids(scope)
        item: dict[str, Any] = {
            "event_id": str(uuid.uuid4()),
            "timestamp": iso_now(),
            "level": level if level in ERROR_LEVELS else ("error" if error is not None else "info"),
            "environment": self.options.environment,
            "trace_id": trace_id or secrets.token_hex(16),
            "span_id": span_id or secrets.token_hex(8),
            "exceptions": chain,
            "mechanism": {"type": mechanism, "handled": opts.get("handled") is not False, "synthetic": error is None},
            "breadcrumbs": list(scope.breadcrumbs),
            "tags": tags,
            "context": dict(list(context_block.items())[:MAX_PROPERTIES - self._context_size]),
        }
        if self.options.release:
            item["release"] = self.options.release
        if ok:
            for key, value in (("user_id", user), ("device_id", device), ("session_id", session)):
                if value:
                    item[key] = value
        if opts.get("request") is not None:
            item["request"] = self._norm.props(opts["request"])
        elif scope.request is not None:
            url = scope.request["url"]
            item["request"] = {**scope.request, "url": urllib.parse.urlsplit(url)._replace(path=route).geturl() if route else url}
        if isinstance(opts.get("fingerprint"), (list, tuple)):
            item["fingerprint"] = [truncate(str(p), 128) for p in opts["fingerprint"][:8]]
        admitted = self._admit(item, self.options.before_send, "error", self.rates["errors"], None)
        if admitted is None or not self._enqueue(ERRORS, "error", admitted):
            return ""
        return str(admitted.get("event_id") or "")

    def _ignored(self, error: BaseException | None, kind: str, text: str) -> bool:
        for rule in self.options.ignore_errors:
            try:
                if isinstance(rule, str) and (rule in kind or rule in text):
                    return True
                if isinstance(rule, re.Pattern) and (rule.search(kind) or rule.search(text)):
                    return True
                if isinstance(rule, type) and error is not None and isinstance(error, rule):
                    return True
            except Exception:
                continue
        return False

    @guarded()
    def track(self, name: object, properties: object = None, options: object = None) -> None:
        """Sends an analytics event. Names starting with $ are the SDK's own."""
        if not self._active or self._closed or not self.products["events"]:
            return
        if not isinstance(name, str) or not name:
            self._say("warn", "track", "track needs a non-empty string name; the event was dropped")
            self._count("invalid", "event")
            return
        if name.startswith("$"):
            self._say("warn", f"reserved:{name}", f"event names starting with $ are reserved; {name!r} was dropped")
            self._count("invalid", "event")
            return
        opts: Mapping[str, Any] = options if isinstance(options, Mapping) else {}
        scope = self._scope()
        user, device, session, ok = self._identity(scope, opts)
        if not ok:
            self._count("invalid", "event")
            return
        route = scope.current_route()
        context: dict[str, Any] = {"$route": route} if route else {}
        payload = {**scope.registered, **self._norm.props(properties)}
        room = MAX_PROPERTIES - self._context_size - len(context)
        if len(payload) > room:
            left = len(payload) - room
            self._say("warn", "too_many_properties", f"an event carries at most {MAX_PROPERTIES} properties with its context; {left} were left out")
            payload = dict(list(payload.items())[:room])
        item: dict[str, Any] = {"name": name, "event_id": str(uuid.uuid4()), "timestamp": iso_now()}
        for key, value in (("user_id", user), ("device_id", device), ("session_id", session)):
            if value:
                item[key] = value
        item["payload"] = payload
        item["context"] = context
        admitted = self._admit(item, self.options.before_track, "event", self.rates["events"], user or device)
        if admitted is not None:
            self._enqueue(EVENTS, "event", admitted)

    @guarded()
    def identify(self, user_id: object, set: object = None, set_once: object = None, options: object = None) -> None:  # noqa: A002
        """Links the current device to a person, sets traits, and makes them the scope's user."""
        if not self._active or self._closed:
            return
        uid = valid_id(user_id)
        if uid is None:
            self._say("warn", "identify", f"identify ignored an invalid user id: {truncate(label(user_id), 60)}")
            self._count("invalid", "identify")
            return
        scope = self._scope()
        scope.user_id = uid
        opts: Mapping[str, Any] = options if isinstance(options, Mapping) else {}
        device = valid_id(opts.get("device_id")) or scope.device_id
        self._send_traits(uid, device, set, set_once, None, always=True)

    @guarded()
    def set_traits(self, set: object = None, set_once: object = None) -> None:  # noqa: A002
        self._traits_for_user(set, set_once, None)

    @guarded()
    def unset_traits(self, keys: object) -> None:
        self._traits_for_user(None, None, keys)

    def _traits_for_user(self, set_: object, set_once: object, unset: object) -> None:
        if not self._active or self._closed:
            return
        scope = self._scope()
        user = scope.user()
        if user is None:
            self._say("warn", "traits", "traits need a user: call identify or set_user first")
            return
        self._send_traits(user, None, set_, set_once, unset)

    def _send_traits(self, user: str, device: str | None, set_: object, set_once: object, unset: object, always: bool = False) -> None:
        sets, once, unsets, drops = parse_traits(set_, set_once, unset, self._norm.redacted)
        if drops:
            self._say("warn", "traits", f"traits left out: {json.dumps(drops)[:300]}")
        entry: dict[str, Any] = {"user_id": user}
        if device:
            entry["device_id"] = device
        for key, value in (("$set", sets), ("$set_once", once), ("$unset", unsets)):
            if value:
                entry[key] = value
        if always or len(entry) > 1:
            self._enqueue(EVENTS, "identify", entry)

    def _hook(self, hook: Callable[[dict[str, Any]], Any], item: dict[str, Any], category: str) -> dict[str, Any] | None:
        try:
            result = hook(item)
        except Exception as error:
            self._say("warn", f"hook:{category}", f"a before-send hook raised, and that {category} was dropped: {error!r}")
            self._count("before_send", category)
            return None
        if result is None:
            self._count("before_send", category)
            return None
        if not isinstance(result, dict):
            self._say("warn", f"hook:{category}", f"a before-send hook returned {type(result).__name__}, not a dict; the {category} was dropped")
            self._count("before_send", category)
            return None
        return result

    def _admit(self, item: dict[str, Any], hook: Callable[[dict[str, Any]], Any] | None, category: str, rate: float,
               unit: str | None) -> dict[str, Any] | None:
        if hook is not None:
            result = self._hook(hook, item, category)
            if result is None:
                return None
            item = result
        if rate < 1 and not self._unsampled and not ((fnv1a(unit) if unit is not None else random.random()) < rate):
            self._count("sample_rate", category)
            return None
        return item

    def _enqueue(self, stream: Stream, category: str, item: dict[str, Any]) -> bool:
        if not self._active or self._closed:
            return False
        try:
            text = dumps(item)
        except (TypeError, ValueError) as error:
            self._say("warn", f"unserialisable:{category}", f"a {category} could not be serialised and was dropped: {error}")
            self._count("invalid", category)
            return False
        self._check_fork()
        queued = self._dispatcher.enqueue(stream, Entry(text, category))
        self._ensure_sender()
        return queued

    # logs

    def _emit_log(self, level: str, message: object, attributes: object = None, error: BaseException | None = None,
                  capture: bool = True, time_ns: int | None = None) -> None:
        try:
            if not self._active or self._closed:
                return
            attrs: dict[str, Any] = {}
            if isinstance(attributes, Mapping):
                attrs = dict(attributes)
                if isinstance(attrs.get("exception"), BaseException):
                    error = attrs.pop("exception")
            severity = LEVELS.get(level, 9)
            if error is not None and capture and severity >= 17 and self.products["errors"]:
                self._capture(error, None, {"mechanism": "logger", "handled": True})
            if not self.products["logs"]:
                return
            try:
                body = truncate(message if isinstance(message, str) else str(message), 32768)
            except Exception:
                body = "[Unreadable]"
            attrs = self._attr_norm.props(attrs, 128)
            if error is not None:
                attrs["exception.type"] = type(error).__qualname__
                attrs["exception.message"] = _errors.describe(error)
                attrs["exception.stacktrace"] = truncate("".join(traceback.format_exception(type(error), error, error.__traceback__)), 16384)
            scope = self._scope()
            attrs.update(self._identity_attributes(scope))
            trace_id, span_id = self._trace_ids(scope)
            record: dict[str, Any] = {
                "time_unix_nano": time_ns or time.time_ns(), "severity_text": level, "severity_number": severity,
                "body": body, "attributes": attrs, "trace_id": trace_id, "span_id": span_id,
            }
            hook = self.options.before_send_log
            if hook is not None:
                result = self._hook(hook, record, "log")
                if result is None:
                    return
                record = result
            otlp: dict[str, Any] = {
                "timeUnixNano": str(record["time_unix_nano"]), "observedTimeUnixNano": str(time.time_ns()),
                "severityNumber": record["severity_number"], "severityText": record["severity_text"],
                "body": {"stringValue": record["body"]}, "attributes": otlp_attributes(record["attributes"]),
            }
            if record.get("trace_id"):
                otlp["traceId"] = record["trace_id"]
                otlp["spanId"] = record["span_id"]
            self._enqueue(LOGS, "log", otlp)
        except Exception as failure:
            self._say("warn", "log", f"a log record failed inside the SDK and was dropped: {failure!r}")

    # heartbeats

    @guarded()
    def check_in(self, token: object, status: object = "ok", run_id: object = None, body: object = None) -> None:
        """Pings a heartbeat: "start", "ok", "fail" or an exit code. Queued for the sender: never raises, never waits on the network."""
        if not self._active or self._closed:
            return
        if not isinstance(token, str) or not token or "/" in token:
            self._say("warn", "check_in", "check_in needs the heartbeat's token")
            return
        if isinstance(status, int) and not isinstance(status, bool) and 0 <= status <= 255:
            signal = str(status)
        elif status in ("ok", "start", "fail"):
            signal = "" if status == "ok" else str(status)
        else:
            self._say("warn", "check_in", "check_in status is 'start', 'ok', 'fail' or an exit code 0-255")
            return
        url = f"{self._dispatcher.host}/v1/check-ins/{urllib.parse.quote(token, safe='')}" + (f"/{signal}" if signal else "")
        if isinstance(run_id, str) and run_id:
            url += "?rid=" + urllib.parse.quote(run_id, safe="")
        self._ensure_sender()
        if not self._dispatcher.ping(signal, url, truncate(str(body), 10000).encode() if body is not None else b""):
            self._say("warn", "check_in:full", f"a heartbeat ping ({signal or 'ok'}) was dropped: {MAX_PINGS} are already waiting to be sent")

    def with_heartbeat(self, token: str, fn: Callable[[], Any]) -> Any:
        """Sends start, runs fn, then ok, or fail with the error's message. Returns what fn returns."""
        if not callable(fn):
            self._say("warn", "with_heartbeat", "with_heartbeat needs a callable; nothing was run")
            return None
        run = uuid.uuid4().hex
        if inspect.iscoroutinefunction(fn):
            async def run_async() -> Any:
                self.check_in(token, "start", run)
                try:
                    value = await fn()
                except BaseException as error:
                    self.check_in(token, *_outcome(error), run, _errors.describe(error))
                    raise
                self.check_in(token, "ok", run)
                return value

            return run_async()
        self.check_in(token, "start", run)
        try:
            value = fn()
        except BaseException as error:
            self.check_in(token, *_outcome(error), run, _errors.describe(error))
            raise
        self.check_in(token, "ok", run)
        return value

    # lifecycle

    @guarded(False)
    def flush(self, timeout_ms: object = None) -> bool:
        """Sends what is queued and waits. True when all of it was accepted."""
        if self._close_result is not None:
            return self._close_result
        if not self._active:
            return True
        self._check_fork()
        return self._dispatcher.drain(time.monotonic() + self._budget(timeout_ms))

    @guarded(False)
    def close(self, timeout_ms: object = None) -> bool:
        """A final flush, then nothing more is sent. Every call returns the first call's outcome."""
        self._closed = True
        self._check_fork()
        with self._close_lock:
            if self._close_result is not None:
                return self._close_result
            result = True
            if self._active:
                pending = self._dispatcher.pending()
                if pending:
                    self._say("debug", "closing", f"sending {pending} pending record(s) before closing")
                result = self._dispatcher.drain(time.monotonic() + self._budget(timeout_ms))
                self._dispatcher.abandon("send_error")
                self._notify()
            for teardown in self._teardowns:
                try:
                    teardown()
                except Exception:
                    pass
            clients.discard(self)
            self._close_result = result
            return result

    shutdown = close

    def _budget(self, timeout_ms: object) -> float:
        if isinstance(timeout_ms, (int, float)) and not isinstance(timeout_ms, bool) and timeout_ms > 0:
            return float(timeout_ms) / 1000
        return self.options.shutdown_timeout_ms / 1000


def _outcome(error: BaseException) -> tuple[object]:
    if isinstance(error, SystemExit):
        code = error.code
        return (code if isinstance(code, int) and 0 <= code <= 255 else 0 if code is None else 1,)
    return ("fail",)


def _check_uwsgi(say: Callable[[str, str, str], None]) -> None:
    try:
        from uwsgi import opt  # type: ignore[import-not-found,import-untyped,unused-ignore]
    except ImportError:
        return
    enabled = opt.get("enable-threads")
    if "threads" not in opt and enabled in (None, False, b"0", b"false", "0", "false"):
        say("warn", "uwsgi", "uWSGI runs without threads, so nothing can be sent. Start it with --enable-threads")


def _version(text: str) -> tuple[int, ...]:
    return tuple(int(p) for p in re.findall(r"\d+", text)[:3])
