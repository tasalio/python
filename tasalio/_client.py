from __future__ import annotations

import contextvars
import datetime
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
from collections import OrderedDict
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from . import _errors
from ._normalize import MAX_PROPERTIES, Normalizer, dumps, fnv1a, label, parse_traits, reduce_path, reduce_span_urls, reduce_url, request_headers, valid_id
from ._options import DEVELOPMENT, Options, parse
from ._redact import FILTERED, SLACK, Scrubber, matches, tail, truncate, words
from ._scope import (
    CLIENT,
    CONSUMER,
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
from ._transport import ERRORS, EVENTS, LOGS, MAX_PINGS, SPANS, USER_AGENT, VERSION, Dispatcher, Entry, HttpTransport, Ping, Stream, otlp_attributes, sending

SPEC = "1.6.0"
LEVELS = {
    "trace": 1, "debug": 5, "info": 9, "notice": 10, "warn": 13, "warning": 13, "error": 17, "critical": 18, "alert": 19,
    "emergency": 21, "fatal": 21, "off": 1000,
}
ERROR_LEVELS = ("fatal", "error", "warning", "info")
IDENTITY_ATTRIBUTES = frozenset(("user.id", "device.id", "session.id"))
LONG_ATTRIBUTES = dict.fromkeys(("exception.stacktrace", "db.query.text", "db.statement"), 16384)
MAX_ATTRIBUTES = 128
MAX_BODY_BYTES = 32768
EVENT_FIELDS = frozenset(("name", "event_id", "timestamp", "user_id", "device_id", "session_id", "trace_id", "span_id"))
# contracts/bot-user-agents.json, lowercased.
BOTS = (
    "googlebot", "bingbot", "ahrefsbot", "semrushbot", "yandexbot", "duckduckbot", "baiduspider", "facebookexternalhit",
    "twitterbot", "applebot", "petalbot", "headlesschrome", "phantomjs", "lighthouse", "tasalio-uptime",
)

MAX_OUTPUT_BYTES = 10_000
TOKEN = re.compile(r"[0-9a-f]{32}")
RUN_ID = re.compile(r"[A-Za-z0-9-]{1,36}")

clients: weakref.WeakSet[Client] = weakref.WeakSet()


class Heartbeat:
    """What start_heartbeat returns: tick() says the worker's loop is alive, stop() ends the pings."""

    def __init__(self, handle: str, interval: float, monitor: object = None) -> None:
        self.handle = handle
        self.interval = interval
        self.next_at = float("inf")
        self.monitor = monitor
        self.ticked: bool | None = None
        self.stopped = False
        self.lock = threading.Lock()

    def tick(self) -> None:
        self.ticked = True

    def stop(self) -> None:
        self.stopped = True


class _Scrubber(Scrubber):
    """A client's redaction, plus the keys a framework filters for the unit of work that is running (section 19.2)."""

    def __init__(self, scope: contextvars.ContextVar[Scope | None], keys: Iterable[object] = (), values: Iterable[object] = ()) -> None:
        super().__init__(keys, values)
        self._scope = scope

    def key(self, name: str) -> bool:
        if super().key(name):
            return True
        scope = self._scope.get()
        if scope is None or scope.key_resolver is None:
            return False
        try:
            return matches(name, (words(entry) for entry in scope.key_resolver() if isinstance(entry, str)))
        except Exception:
            return False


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
        self._capture_lock = threading.Lock()
        self._sender_lock = threading.RLock()
        self._wake: threading.Event | None = None
        self._thread: threading.Thread | None = None
        self._pid = os.getpid()
        self._said: dict[str, float] = {}
        self._log: Any = logging.getLogger("tasalio")
        self._scope_var: contextvars.ContextVar[Scope | None] = contextvars.ContextVar(f"tasalio_scope_{id(self)}", default=None)
        self._redact_with(_Scrubber(self._scope_var))
        self._hooking: contextvars.ContextVar[bool] = contextvars.ContextVar(f"tasalio_hooking_{id(self)}", default=False)
        self._shapes: OrderedDict[tuple[Any, ...], list[float]] = OrderedDict()
        self._log_floor = LEVELS["info"]
        self._log_tokens = 0.0
        self._log_at = time.monotonic()
        self._span_var: contextvars.ContextVar[Span | None] = contextvars.ContextVar(f"tasalio_span_{id(self)}", default=None)
        self._root = Scope(self)
        self._recent: dict[tuple[Any, ...], float] = {}
        self._teardowns: list[Callable[[], None]] = []
        self.integrations: set[str] = set()
        self._otel_tracer: Any = None
        self._log_handler: Any = None
        self._beats: dict[str, Heartbeat] = {}
        self._runs: dict[str, tuple[str, float]] = {}
        self._config_loaded = threading.Event()
        self._config_expires = 0.0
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
        scrub = _Scrubber(self._scope_var, opts.redacted_keys, [*opts.redact_values, opts.key])
        if opts.redact_env_values:
            scrub.add(scrub.env(os.environ))
        self._redact_with(scrub)
        self._log_floor = LEVELS[opts.log_level]
        self._log_tokens = opts.max_logs_per_second * 10.0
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
        self._own_products, self._own_rates = dict(self.products), dict(self.rates)
        self.service = opts.service or os.environ.get("OTEL_SERVICE_NAME") or os.path.basename(os.getcwd()) or "python"
        context: dict[str, Any] = {
            "$lib": "tasalio-python", "$lib_version": VERSION, "$spec": SPEC, "environment": opts.environment,
            "$runtime": "python", "$runtime_version": platform.python_version(),
        }
        if opts.release:
            context["release"] = opts.release
        if opts.server_name:
            context["$server_name"] = opts.server_name
        self._context_size = len(context)
        resource = {
            "service.name": self.service, "service.version": opts.release, "deployment.environment.name": opts.environment,
            "telemetry.sdk.name": "tasalio-python", "telemetry.sdk.version": VERSION, "telemetry.sdk.language": "python",
            "host.name": opts.server_name,
        }
        self._dispatcher = Dispatcher(
            opts.host, key, opts.transport or HttpTransport(opts.host, opts.ca_certs, self._say), self._say, opts.max_queue_size,
            opts.flush_at, opts.request_timeout_ms / 1000, context, resource, self._notify, opts.max_queue_bytes, opts.max_batch_size,
        )
        # "all" is off in development like the default: only an explicit True checks in from a laptop.
        self._heartbeats = opts.heartbeats is True or (opts.heartbeats is not False and opts.environment.lower() not in DEVELOPMENT)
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

    def _redact_with(self, scrub: Scrubber) -> None:
        """The normalisers: the ones that redact make what is sent, the raw ones what a before-send hook sees first."""
        self._scrub = scrub
        self._norm = Normalizer(scrub)
        self._raw = Normalizer()
        self._wide = Normalizer(scrub, max_string=1024)
        # "session" is a sensitive word, but a span's own session.id is what links it to its session.
        otlp: dict[str, Any] = {"max_string": 2048, "keep": IDENTITY_ATTRIBUTES, "long": LONG_ATTRIBUTES, "max_key": 255}
        self._attr_norm = Normalizer(scrub, **otlp)
        self._attr_raw = Normalizer(None, **otlp)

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
                    self._write(self._log.debug, message)
                return
            now = time.monotonic()
            if now - self._said.get(cause, -1e9) < 60:
                return
            self._said[cause] = now
            self._write(self._log.error if level == "error" else self._log.warning, message)
        except Exception:
            pass

    def _write(self, write: Callable[[str], Any], message: str) -> None:
        # The SDK's own lines never come back as log records, whatever logger they are written to.
        token = sending.set(True)
        try:
            write("tasalio: " + message)
        finally:
            sending.reset(token)

    def _count(self, reason: str, category: str) -> None:
        self._check_fork()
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
            self._capture_lock = threading.Lock()
            self._wake = None
            self._thread = None
            self._beats = {}
            self._runs = {}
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
                    # Started outside the app's context, so the sender never carries the scope of the request that woke it.
                    contextvars.Context().run(thread.start)
                except RuntimeError as error:
                    self._say("debug", "sender", f"the sender could not start ({error}); what is queued goes at flush or close")
                    return
                self._thread = thread

    def _run(self, wake: threading.Event) -> None:
        while not self._closed:
            try:
                if time.monotonic() >= self._config_expires:
                    self._load_config()
                d = self._dispatcher
                wake.wait(min(self.options.flush_interval_ms / 1000, max(0.05, d.ping_due()), self._beat()))
                wake.clear()
                if self._closed or os.getpid() != self._pid:
                    return
                self._send_due()
            except Exception as error:
                self._say("warn", "sender", f"the sender hit an internal error and keeps going: {error!r}")
                time.sleep(1)

    def _send_due(self) -> None:
        d = self._dispatcher
        now = time.monotonic()
        if d.pending() or (d.reports and now >= d.next_report):
            d.drain(now + self.options.shutdown_timeout_ms / 1000)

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
        # Each config replaces the last: what it no longer turns down goes back to the code's own value, never above it.
        self._active = not self._closed
        given = body.get("services")
        services: dict[str, Any] = given if isinstance(given, dict) else {}
        paused = set()
        for product, stream in (("errors", ERRORS), ("events", EVENTS), ("logs", LOGS), ("traces", SPANS)):
            self.products[product] = self._own_products[product] and services.get(product) is not False
            if not self.products[product]:
                paused.add(stream)
        self._dispatcher.paused = paused
        for product, name in (("errors", "error_sample_rate"), ("events", "event_sample_rate"), ("traces", "traces_sample_rate")):
            value, own = body.get(name), self._own_rates[product]
            if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 1:
                self.rates[product] = min(own, value) if name in self._explicit else float(value)
            else:
                self.rates[product] = own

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
               request: dict[str, Any] | None = None, method: str | None = None, bot: bool = False) -> Unit:
        """Start a unit of work (a request, job or task). Framework adapters call this; finish() ends it."""
        scope = self._fresh(headers)
        if bot:
            # A crawler or an uptime probe gets no trace; what it breaks is still captured.
            scope.sampled = False
        scope.request = request
        span = self._new_span(name, kind, scope, None, attributes)
        scope.span_id = span.span_id
        return Unit(self, scope, span, method)

    def _begin_request(self, headers: Mapping[str, str], method: str, scheme: str, host: str, path: str) -> Unit:
        """An incoming request's unit: section 19 decides which headers and how much of the path leave."""
        path = reduce_path(path)
        opts = self.options
        attributes = {"http.request.method": method, "url.path": path, "server.address": host.split(":")[0]}
        request = {"method": method, "url": truncate(f"{scheme}://{host}{path}", 1024),
                   "headers": request_headers(headers, opts.send_default_pii, self._scrub, opts.request_headers)}
        agent = (header(headers, "user-agent") or "").lower()
        return self._begin(headers, method, SERVER, attributes, request, method, bot=any(b in agent for b in BOTS))

    def _carried(self) -> dict[str, str]:
        """What a job takes from the unit of work that queues it, for the job's own metadata: its trace and identity."""
        scope = self._scope_var.get()
        if not self._active or scope is None:
            return {}
        span = self._span_var.get()
        sampled = "01" if scope.sampled else "00"
        trace = span.traceparent() if span is not None else f"00-{scope.trace_id}-{scope.span_id}-{sampled}" if scope.trace_id and scope.span_id else ""
        carried = {"tasalio_trace": trace, "tasalio_baggage": baggage(scope), "tasalio_user": scope.user()}
        return {key: value for key, value in carried.items() if value}

    def _begin_job(self, carried: Mapping[str, object], name: str, system: str, queue: object) -> Unit:
        """A job's unit, continuing the trace and identity that _carried put in its metadata."""
        headers = {"traceparent": carried.get("tasalio_trace"), "baggage": carried.get("tasalio_baggage")}
        attributes = {"messaging.system": system, "messaging.destination.name": queue}
        unit = self._begin({k: v for k, v in headers.items() if isinstance(v, str) and v}, name, CONSUMER, attributes)
        unit.scope.user_id = valid_id(carried.get("tasalio_user"))
        return unit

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
        return Span(self, truncate(name, 512 + SLACK), kind, trace_id, parent_id, recording, state, scope,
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
        if span.recording:
            self._send_span({
                "name": span.name, "trace_id": span.trace_id, "span_id": span.span_id, "parent_span_id": span.parent_id, "kind": span.kind,
                "start_time_unix_nano": span.start_ns, "end_time_unix_nano": span.end_ns, "attributes": span.attributes, "error": span.error,
            }, self._identity_attributes(span.scope))

    def _send_span(self, span: dict[str, Any], identity: Mapping[str, str]) -> None:
        """Every span, the SDK's own and OpenTelemetry's: before_send_span, then redaction, then the queue."""
        if not self._active or not self.products["traces"]:
            return
        hook = None if self._hooking.get() else self.options.before_send_span
        norm = self._attr_norm if hook is None else self._attr_raw
        attributes = norm.props(span["attributes"] if hook else reduce_span_urls(span["attributes"]), MAX_ATTRIBUTES - 3)
        attributes.update(identity)
        error = span["error"]
        readable = {**span, "name": norm.text(span["name"], 512), "attributes": attributes, "error": None if error is None else norm.text(error, 1024)}
        if hook is not None:
            result = self._hook(hook, readable, "span")
            if result is None:
                return
            readable = result
            for key, limit in (("name", 512), ("error", 1024)):
                if readable.get(key) is not None:
                    readable[key] = self._scrub.text(readable[key] if isinstance(readable[key], str) else label(readable[key]), limit)
            readable["attributes"] = self._attr_norm.props(reduce_span_urls(readable.get("attributes")), MAX_ATTRIBUTES)
        error = readable.get("error")
        otlp: dict[str, Any] = {
            "traceId": readable["trace_id"], "spanId": readable["span_id"], "name": readable["name"], "kind": readable["kind"],
            "startTimeUnixNano": str(readable["start_time_unix_nano"]), "endTimeUnixNano": str(readable["end_time_unix_nano"]),
            "attributes": otlp_attributes(readable["attributes"]),
            "status": {"code": 0} if error is None else {"code": 2, **({"message": error} if error else {})},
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
            # Per client: each one reports an error once, sampled out included, so a second capture never rolls again.
            seen = getattr(error, "__tasalio_seen__", None)
            if isinstance(seen, set) and id(self) in seen:
                return ""
            try:
                error.__tasalio_seen__ = {*(seen if isinstance(seen, set) else ()), id(self)}  # type: ignore[attr-defined]
            except Exception:
                pass
        scope = self._scope()
        user, device, session, ok = self._identity(scope, opts)
        lines = self.options.source_context_lines
        synthetic = error is None
        now = time.monotonic()
        shape: tuple[Any, ...] | None = None
        thrown = error.__traceback__ if error is not None else None
        if error is not None and thrown is not None:
            # A repeat is told from where it was raised, before its stack is read.
            while thrown.tb_next is not None:
                thrown = thrown.tb_next
            shape = (type(error).__qualname__, _errors.describe(error), thrown.tb_frame.f_code.co_filename, thrown.tb_lineno, user, device)
            if self._repeat(shape, now, mark=False):
                return ""
        if error is not None:
            chain = _errors.exceptions(error, lines)
            if thrown is None:
                # Never thrown, so it has no stack of its own: the capture site's stands in.
                chain[0]["stack"] = _errors.frames_here(lines)
                synthetic = True
        else:
            chain = [{"type": "Message", "value": truncate(message or "", 8192 + SLACK), "stack": _errors.frames_here(lines)}]
        kind, text = chain[0]["type"], chain[0]["value"]
        if any(n in text for n in _errors.NOISE) or self._ignored(error, kind, text):
            self._count("event_processor", "error")
            return ""
        if shape is None:
            top = chain[0]["stack"][-1] if chain[0]["stack"] else {}
            shape = (kind, text, top.get("file"), top.get("line"), user, device)
        if self._repeat(shape, now, mark=True) or not self._valve(shape[:4], now):
            return ""
        level = level if level in ERROR_LEVELS else opts.get("level")
        context_block = dict(scope.context)
        if opts.get("context") is not None:
            context_block.update(self._raw.props(opts["context"]))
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
            "event_id": self._event_id(opts),
            "timestamp": self._timestamp(opts),
            "level": level if level in ERROR_LEVELS else ("error" if error is not None else "info"),
            "environment": self.options.environment,
            "trace_id": trace_id or secrets.token_hex(16),
            "span_id": span_id or secrets.token_hex(8),
            "exceptions": chain,
            "mechanism": {"type": mechanism, "handled": opts.get("handled") is not False, "synthetic": synthetic},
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
            item["request"] = self._raw.props(opts["request"])
        elif scope.request is not None:
            url = scope.request["url"]
            item["request"] = {**scope.request, "url": urllib.parse.urlsplit(url)._replace(path=route).geturl() if route else url}
        if isinstance(opts.get("fingerprint"), (list, tuple)):
            item["fingerprint"] = [p if isinstance(p, str) else label(p) for p in opts["fingerprint"][:8]]
        admitted = self._admit(item, None if self._hooking.get() else self.options.before_send, "error", self.rates["errors"], None)
        if admitted is None or not self._enqueue(ERRORS, "error", admitted):
            return ""
        return str(admitted.get("event_id") or "")

    def _repeat(self, shape: tuple[Any, ...], now: float, mark: bool) -> bool:
        """The same error from the same place within a second is counted once, across threads."""
        self._check_fork()
        with self._capture_lock:
            if self._recent.get(shape, 0.0) <= now:
                if mark:
                    if len(self._recent) > 1000:
                        self._recent = {k: v for k, v in self._recent.items() if v > now}
                    self._recent[shape] = now + 1.0
                return False
        self._count("deduplicated", "error")
        return True

    def _valve(self, shape: tuple[Any, ...], now: float) -> bool:
        """max_errors_per_minute of one error shape, for the 50 shapes seen last: a storm is counted, not sent."""
        with self._capture_lock:
            shapes = self._shapes
            window = shapes.pop(shape, None)
            if window is None or now - window[0] >= 60:
                window = [now, 0]
            shapes[shape] = window
            if len(shapes) > 50:
                shapes.popitem(last=False)
            window[1] += 1
            within = window[1] <= self.options.max_errors_per_minute
        if within:
            return True
        self._say("warn", "error_valve", f"one error is thrown more than {self.options.max_errors_per_minute} times a minute; the rest are counted, not sent")
        self._count("ratelimit", "error")
        return False

    def _event_id(self, opts: Mapping[str, Any]) -> str:
        given = opts.get("event_id")
        if given is not None:
            try:
                return str(given if isinstance(given, uuid.UUID) else uuid.UUID(given))
            except (ValueError, TypeError, AttributeError):
                self._say("warn", "event_id", "event_id needs a UUID; a new one was made")
        return str(uuid.uuid4())

    def _timestamp(self, opts: Mapping[str, Any]) -> str:
        given = opts.get("timestamp")
        if given is not None:
            try:
                if isinstance(given, datetime.datetime):
                    at = given
                else:
                    # Python 3.10 reads a fraction of exactly 3 or 6 digits, and no Z.
                    at = datetime.datetime.fromisoformat(re.sub(r"(\.\d{1,6})\d*", lambda m: m.group(1).ljust(7, "0"), given).replace("Z", "+00:00"))
                at = at.astimezone(datetime.timezone.utc) if at.tzinfo else at.replace(tzinfo=datetime.timezone.utc)
                return at.strftime("%Y-%m-%dT%H:%M:%S.") + f"{at.microsecond // 1000:03d}Z"
            except (ValueError, TypeError, AttributeError, OverflowError):
                self._say("warn", "timestamp", "timestamp needs a datetime or an ISO 8601 string; the time now was used")
        return iso_now()

    def _redact_crumb(self, crumb: dict[str, Any]) -> dict[str, Any]:
        return {k: self._norm.props(v) if k == "data" else self._scrub.text(v, 1024) if isinstance(v, str) else v for k, v in crumb.items()}

    def _redact_error(self, item: dict[str, Any]) -> None:
        """Section 19 over a whole error, after before_send: nothing a hook or the app put in it leaves unredacted."""
        text = self._scrub.text

        def texts(values: Any, limit: int) -> list[str]:
            return [text(v if isinstance(v, str) else label(v), limit) for v in values] if isinstance(values, list) else []

        for exception in item.get("exceptions") or []:
            if not isinstance(exception, dict):
                continue
            exception["value"] = text(exception["value"] if isinstance(exception.get("value"), str) else "", 8192)
            for frame in exception.get("stack") or []:
                if isinstance(frame, dict) and "context_line" in frame:
                    frame["pre_context"] = texts(frame.get("pre_context"), _errors.MAX_LINE_BYTES)
                    frame["context_line"] = texts([frame["context_line"]], _errors.MAX_LINE_BYTES)[0]
                    frame["post_context"] = texts(frame.get("post_context"), _errors.MAX_LINE_BYTES)
        item["breadcrumbs"] = [self._redact_crumb(c) for c in item.get("breadcrumbs") or [] if isinstance(c, dict)]
        tags = item.get("tags")
        item["tags"] = {k: FILTERED if self._scrub.key(k) else text(v, 200) if isinstance(v, str) else v
                        for k, v in tags.items() if isinstance(k, str)} if isinstance(tags, dict) else {}
        context = item.get("context")
        notes = context.get("notes") if isinstance(context, dict) else None
        item["context"] = self._norm.props(context)
        if isinstance(notes, list):
            item["context"]["notes"] = texts(notes, 1024)
        if "request" in item:
            item["request"] = self._wide.props(item["request"])
        if "fingerprint" in item:
            item["fingerprint"] = texts(item["fingerprint"], 128)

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
        hook = None if self._hooking.get() else self.options.before_track
        payload = {**scope.registered, **(self._norm if hook is None else self._raw).props(properties)}
        room = MAX_PROPERTIES - self._context_size - len(context)
        if len(payload) > room:
            left = len(payload) - room
            self._say("warn", "too_many_properties", f"an event carries at most {MAX_PROPERTIES} properties with its context; {left} were left out")
            payload = dict(list(payload.items())[:room])
        item: dict[str, Any] = {"name": truncate(name, 255), "event_id": self._event_id(opts) if opts else str(uuid.uuid4()),
                                "timestamp": self._timestamp(opts) if opts else iso_now()}
        trace_id, span_id = self._trace_ids(scope)
        for key, value in (("user_id", user), ("device_id", device), ("session_id", session), ("trace_id", trace_id), ("span_id", span_id)):
            if value:
                item[key] = value
        item["payload"] = payload
        item["context"] = context
        admitted = self._admit(item, hook, "event", self.rates["events"], user or device)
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
        sets, once, unsets, drops = parse_traits(set_, set_once, unset, self._scrub)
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
        # A capture made by the hook itself is queued without running the hooks again, and its flush sends nothing.
        token = self._hooking.set(True)
        try:
            result = hook(item)
        except Exception as error:
            self._say("warn", f"hook:{category}", f"a before-send hook raised, and that {category} was dropped: {error!r}")
            self._count("before_send", category)
            return None
        finally:
            self._hooking.reset(token)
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
            if category == "event":
                for key, value in item.items():
                    if key in ("payload", "context"):
                        item[key] = self._norm.props(value)
                    elif isinstance(value, str) and key not in EVENT_FIELDS:
                        item[key] = self._scrub.text(value, 255)
        if category == "error":
            self._redact_error(item)
        if rate < 1 and not self._unsampled and not ((fnv1a(unit) if unit is not None else random.random()) < rate):
            self._count("sample_rate", category)
            return None
        return item

    def _enqueue(self, stream: Stream, category: str, item: dict[str, Any], scope: str | None = None) -> bool:
        if not self._active or self._closed:
            return False
        try:
            text = dumps(item)
        except (TypeError, ValueError) as error:
            self._say("warn", f"unserialisable:{category}", f"a {category} could not be serialised and was dropped: {error}")
            self._count("invalid", category)
            return False
        self._check_fork()
        queued = self._dispatcher.enqueue(stream, Entry(text, category, scope))
        self._ensure_sender()
        return queued

    # logs

    def _emit_log(self, level: str, message: object, attributes: object = None, error: BaseException | None = None,
                  capture: bool = True, time_ns: int | None = None, number: int | None = None, logger: str | None = None) -> None:
        try:
            if not self._active or self._closed:
                return
            severity = number or LEVELS.get(level, 9)
            if type(attributes) is dict and isinstance(attributes.get("exception"), BaseException):
                error = error or attributes["exception"]
                attributes = {k: v for k, v in attributes.items() if k != "exception"}
            if isinstance(message, BaseException):
                error = error or message
            if error is not None and capture and severity >= 17 and self.products["errors"]:
                self._capture(error, None, {"mechanism": "logger", "handled": True})
            if not self.products["logs"] or severity < self._log_floor or not self._admit_log():
                return
            hook = None if self._hooking.get() else self.options.before_send_log
            norm = self._attr_norm if hook is None else self._attr_raw
            attrs = norm.props(attributes, MAX_ATTRIBUTES - 6)
            if isinstance(message, BaseException):
                body = f"{type(message).__qualname__}: {_errors.describe(message)}"
            elif isinstance(message, Mapping):
                # A map is the record's attributes, and the body their JSON: never a repr of the map.
                attrs = {**self._attr_norm.props(message, MAX_ATTRIBUTES - 6 - len(attrs)), **attrs}
                body = dumps(self._attr_norm.props(message))
            else:
                body = message if isinstance(message, str) else label(message)
            if error is not None:
                attrs["exception.type"] = type(error).__qualname__
                attrs["exception.message"] = norm.text(_errors.describe(error), 2048)
                attrs["exception.stacktrace"] = norm.text("".join(traceback.format_exception(type(error), error, error.__traceback__)), 16384)
            scope = self._scope()
            attrs.update(self._identity_attributes(scope))
            trace_id, span_id = self._trace_ids(scope)
            record: dict[str, Any] = {
                "time_unix_nano": time_ns or time.time_ns(), "severity_text": level, "severity_number": severity,
                "body": norm.text(body, MAX_BODY_BYTES), "attributes": attrs, "trace_id": trace_id, "span_id": span_id,
            }
            if hook is not None:
                result = self._hook(hook, record, "log")
                if result is None:
                    return
                record = result
                changed = record.get("body")
                record["body"] = self._scrub.text(changed if isinstance(changed, str) else label(changed), MAX_BODY_BYTES)
                record["attributes"] = self._attr_norm.props(record.get("attributes"), MAX_ATTRIBUTES)
            otlp: dict[str, Any] = {
                "timeUnixNano": str(record["time_unix_nano"]), "observedTimeUnixNano": str(time.time_ns()),
                "severityNumber": record["severity_number"], "severityText": record["severity_text"],
                "body": {"stringValue": record["body"]}, "attributes": otlp_attributes(record["attributes"]),
            }
            if record.get("trace_id"):
                otlp["traceId"] = record["trace_id"]
                otlp["spanId"] = record["span_id"]
            self._enqueue(LOGS, "log", otlp, logger)
        except Exception as failure:
            self._say("warn", "log", f"a log record failed inside the SDK and was dropped: {failure!r}")

    def _admit_log(self) -> bool:
        """max_logs_per_second with a burst of ten times that, checked before a line costs anything."""
        rate = self.options.max_logs_per_second
        if not rate:
            return True
        now = time.monotonic()
        self._log_tokens = min(rate * 10.0, self._log_tokens + (now - self._log_at) * rate) - 1
        self._log_at = now
        if self._log_tokens >= 0:
            return True
        self._log_tokens = 0.0
        self._count("ratelimit", "log")
        self._say("warn", "log_valve", f"more than {rate} log lines a second; the newest are counted, not sent (max_logs_per_second)")
        return False

    # heartbeats

    @guarded()
    def check_in(self, handle: object, status: object = "ok", options: object = None, body: object = None, **extra: Any) -> None:
        """One check-in for the heartbeat with this handle: "start", "ok", "fail" or an exit code.

        Options: run_id, duration_ms, output, and monitor to create or update the heartbeat from code. Queued for the
        sender: never raises, never waits on the network. A 32-character hex token is pinged on its own route.
        """
        if self._active and not self._closed:
            self._check_in(handle, status, options, body, extra)

    def _check_in(self, handle: object, status: object, options: object = None, body: object = None, extra: Mapping[str, Any] | None = None) -> None:
        opts: dict[str, Any] = {"run_id": options, "output": body} if isinstance(options, str) else dict(options) if isinstance(options, Mapping) else {}
        opts.update(extra or {})
        if not isinstance(handle, str) or not handle or "/" in handle:
            self._say("warn", "check_in", "check_in needs the heartbeat's handle")
            return
        code: int | None = None
        if isinstance(status, (int, float)) and not isinstance(status, bool):
            # Never clamped or wrapped: -1 must not become success, nor 256 become 0.
            code = int(status) if status in range(1, 256) else None
            status = "ok" if status == 0 else "fail"
        elif status not in ("ok", "start", "fail"):
            self._say("warn", "check_in", "check_in status is 'start', 'ok', 'fail' or an exit code")
            return
        if not self._heartbeats:
            self._say("debug", "check_in:off", f"heartbeats are off in {self.options.environment}; set heartbeats=True to check in from here")
            return
        d = self._dispatcher
        given = opts.get("run_id")
        run = given if isinstance(given, str) and RUN_ID.fullmatch(given) else None
        output = opts.get("output")
        if output is not None:
            text = tail(output if isinstance(output, str) else label(output), MAX_OUTPUT_BYTES + SLACK)
            output = tail(self._scrub.text(text, MAX_OUTPUT_BYTES + SLACK), MAX_OUTPUT_BYTES)
        headers = {"User-Agent": USER_AGENT}
        if TOKEN.fullmatch(handle):
            signal = "" if status == "ok" else str(code) if code else str(status)
            url = f"{d.host}/v1/check-ins/{handle}" + (f"/{signal}" if signal else "") + (f"?rid={urllib.parse.quote(run, safe='')}" if run else "")
            ping = Ping(handle, str(status), url, (output or "").encode("utf-8", "replace"), {**headers, "Content-Type": "text/plain"})
        elif d.key.startswith("tsl_pk_"):
            self._say("warn", "check_in:public_key", "a check-in by handle needs the project's secret key tsl_sk_; nothing was sent")
            return
        else:
            item: dict[str, Any] = {"handle": handle, "status": status, "runId": run or str(uuid.uuid4()), "environment": self.options.environment}
            trace_id, span_id = self._trace_ids(self._scope())
            duration = opts.get("duration_ms")
            monitor = opts.get("monitor")
            for key, value in (
                ("durationMs", int(duration) if isinstance(duration, (int, float)) and not isinstance(duration, bool) and duration >= 0 else None),
                ("exitCode", code), ("output", output), ("release", self.options.release), ("traceId", trace_id), ("spanId", span_id),
                ("eventId", opts.get("event_id")), ("monitor", self._raw.props(monitor) if isinstance(monitor, Mapping) else None),
            ):
                if value is not None and value != "":
                    item[key] = value
            headers.update({"Content-Type": "application/json", "Authorization": f"Bearer {d.key}"})
            ping = Ping(handle, str(status), d.host + "/v1/check-ins", dumps(item).encode("utf-8", "replace"), headers)
        self._check_fork()
        self._ensure_sender()
        if not d.ping(ping):
            self._say("warn", "check_in:full", f"a check-in ({status}) was dropped: {MAX_PINGS} are already waiting to be sent")

    def with_heartbeat(self, handle: str, fn: Callable[[], Any], options: object = None) -> Any:
        """Sends start, runs fn in a copy of the current scope, then ok, or fail with the error's type and message. Returns what fn returns."""
        if not callable(fn):
            self._say("warn", "with_heartbeat", "with_heartbeat needs a callable; nothing was run")
            return None
        if inspect.iscoroutinefunction(fn):
            async def run_async() -> Any:
                run = self._run_start(handle, options)
                try:
                    value = await fn()
                except BaseException as error:
                    self._run_end(run, error)
                    raise
                self._run_end(run, None)
                return value

            return run_async()
        run = self._run_start(handle, options)
        try:
            value = fn()
        except BaseException as error:
            self._run_end(run, error)
            raise
        self._run_end(run, None)
        return value

    def _run_start(self, handle: str, options: object = None) -> tuple[str, str, Any]:
        run = str(uuid.uuid4())
        tokens = None
        try:
            scope = self._scope().copy()
            if scope.trace_id is None:
                scope.trace_id, scope.span_id = secrets.token_hex(16), secrets.token_hex(8)
            if isinstance(handle, str) and not TOKEN.fullmatch(handle):
                scope.set_tags({"heartbeat.handle": handle, "heartbeat.run_id": run})
            tokens = self._enter(scope, keep_span=True)
            self._runs[run] = (handle, time.monotonic())
            self.check_in(handle, "start", {"run_id": run, "monitor": options.get("monitor") if isinstance(options, Mapping) else None})
        except Exception as error:
            self._say("warn", "with_heartbeat", f"with_heartbeat failed inside the SDK; the job runs on: {error!r}")
        return handle, run, tokens

    def _run_end(self, started: tuple[str, str, Any], error: BaseException | None) -> None:
        handle, run, tokens = started
        try:
            _, since = self._runs.pop(run, (handle, time.monotonic()))
            opts: dict[str, Any] = {"run_id": run, "duration_ms": (time.monotonic() - since) * 1000}
            status: object = "ok"
            if isinstance(error, SystemExit):
                # An exit made inside the job sends its code: None is 0, and a message is Python's exit status 1.
                code = error.code
                status = 0 if code is None else int(code) if isinstance(code, bool) else code if isinstance(code, (int, float)) else 1
            elif error is not None:
                status = "fail"
                opts["output"] = f"{type(error).__qualname__}: {_errors.describe(error)}"
                if isinstance(error, Exception):
                    opts["event_id"] = self._capture(error, None, {"mechanism": "job", "handled": False}) or None
            self.check_in(handle, status, opts)
        except Exception as failure:
            self._say("warn", "with_heartbeat", f"with_heartbeat failed inside the SDK: {failure!r}")
        finally:
            if tokens is not None:
                self._leave(tokens)

    def start_heartbeat(self, handle: str, options: object = None) -> Heartbeat:
        """For a worker that runs for good: ok now and every interval_ms (60,000, at least 30,000). Returns a heartbeat with tick() and stop()."""
        opts: Mapping[str, Any] = options if isinstance(options, Mapping) else {}
        interval = opts.get("interval_ms")
        interval = float(interval) if isinstance(interval, (int, float)) and not isinstance(interval, bool) else 60_000.0
        beat = Heartbeat(handle, max(30.0, interval / 1000), opts.get("monitor"))
        try:
            self._check_fork()
            known = self._beats.get(handle)
            if known is not None and not known.stopped:
                return known
            if self._active and not self._closed:
                beat.next_at = self._dispatcher.now() + beat.interval
                self._beats[handle] = beat
                self.check_in(handle, "ok", {"monitor": beat.monitor})
                self._notify()
        except Exception as error:
            self._say("warn", "start_heartbeat", f"start_heartbeat failed inside the SDK: {error!r}")
        return beat

    def _beat(self) -> float:
        """Sends the heartbeats that are due. Returns the seconds until the next one."""
        if not self._beats or not self._active or self._closed:
            return float("inf")
        now = self._dispatcher.now()
        wait = float("inf")
        for beat in list(self._beats.values()):
            if beat.stopped:
                self._beats.pop(beat.handle, None)
                continue
            with beat.lock:
                due = now >= beat.next_at
                if due:
                    # Once tick() is in use, a loop that stopped ticking goes silent.
                    alive = beat.ticked is not False
                    beat.ticked = None if beat.ticked is None else False
                    beat.next_at += beat.interval * (1 + (now - beat.next_at) // beat.interval)
            if due and alive:
                self.check_in(beat.handle, "ok")
            wait = min(wait, beat.next_at - now)
        return max(0.05, wait)

    def _fail_runs(self) -> None:
        """A run still open when the process ends did not finish."""
        for run, (handle, since) in list(self._runs.items()):
            self._runs.pop(run, None)
            self._check_in(handle, "fail", {"run_id": run, "duration_ms": (time.monotonic() - since) * 1000})

    # lifecycle

    @guarded(False)
    def flush(self, timeout_ms: object = None) -> bool:
        """Sends what is queued and waits. True when all of it was accepted."""
        if self._close_result is not None:
            return self._close_result
        if not self._active:
            return True
        if self._hooking.get():
            # A before-send hook runs inside a capture, and a capture never waits on the network.
            return False
        self._check_fork()
        return self._dispatcher.drain(time.monotonic() + self._budget(timeout_ms), asked=True)

    def _flush_job(self) -> None:
        """What a queue worker sends after each job (section 16.3). The hold a failure leaves stands, so an ingest that is down costs one job the wait."""
        if self._active and self._close_result is None and not self._hooking.get():
            self._check_fork()
            self._dispatcher.drain(time.monotonic() + self._budget(None))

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
                self._fail_runs()
                self._beats = {}
                pending = self._dispatcher.pending()
                if pending:
                    self._say("debug", "closing", f"sending {pending} pending record(s) before closing")
                result = self._dispatcher.drain(time.monotonic() + self._budget(timeout_ms), asked=True)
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
