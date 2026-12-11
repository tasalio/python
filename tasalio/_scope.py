from __future__ import annotations

import functools
import secrets
import time
import urllib.parse
from collections import deque
from collections.abc import Callable, Collection, Mapping
from typing import TYPE_CHECKING, Any, ParamSpec, TypeVar

from ._errors import describe
from ._normalize import label, valid_id
from ._redact import FILTERED, SLACK, truncate

if TYPE_CHECKING:
    from ._client import Client

P = ParamSpec("P")
R = TypeVar("R")

SERVER, CLIENT, CONSUMER, INTERNAL = 2, 3, 5, 1
MAX_SPANS_PER_TRACE = 1000


def guarded(default: Any = None) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """A public method that can never throw into the app: a failure is logged and the default returned."""

    def wrap(fn: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(fn)
        def inner(*args: P.args, **kwargs: P.kwargs) -> R:
            try:
                return fn(*args, **kwargs)
            except Exception as error:
                owner = args[0] if args else None
                say = getattr(owner, "_say", None)
                if callable(say):
                    try:
                        say("warn", f"internal:{fn.__name__}", f"{fn.__name__} failed inside the SDK and did nothing: {error!r}")
                    except Exception:
                        pass
                return default  # type: ignore[no-any-return]

        return inner

    return wrap


class Scope:
    """What belongs to one unit of work: identity, error annotations, registered properties, trace."""

    def __init__(self, client: Client) -> None:
        self._client = client
        self.user_id: str | None = None
        self.device_id: str | None = None
        self.session_id: str | None = None
        self.tags: dict[str, str] = {}
        self.context: dict[str, Any] = {}
        self.registered: dict[str, Any] = {}
        self.breadcrumbs: deque[dict[str, Any]] = deque(maxlen=50)
        self.request: dict[str, Any] | None = None
        self.route: str | None = None
        self.trace_id: str | None = None
        self.span_id: str | None = None
        self.parent_span_id: str | None = None
        self.sampled: bool | None = None
        self.user_resolver: Callable[[], object] | None = None
        self.route_resolver: Callable[[], str | None] | None = None
        # The key names a framework filters for this unit of work, on top of redacted_keys (section 19.2).
        self.key_resolver: Callable[[], Collection[str]] | None = None

    def _say(self, level: str, cause: str, message: str) -> None:
        self._client._say(level, cause, message)

    def copy(self, fresh: bool = False) -> Scope:
        scope = Scope(self._client)
        scope.tags = dict(self.tags)
        scope.context = dict(self.context)
        scope.registered = dict(self.registered)
        if not fresh:
            scope.user_id, scope.device_id, scope.session_id = self.user_id, self.device_id, self.session_id
            scope.breadcrumbs = deque(self.breadcrumbs, maxlen=50)
            scope.request, scope.route, scope.user_resolver = self.request, self.route, self.user_resolver
            scope.route_resolver, scope.key_resolver = self.route_resolver, self.key_resolver
            scope.trace_id, scope.span_id, scope.parent_span_id, scope.sampled = self.trace_id, self.span_id, self.parent_span_id, self.sampled
        return scope

    def clear(self) -> None:
        fresh = Scope(self._client)
        fresh.trace_id, fresh.span_id, fresh.parent_span_id, fresh.sampled = self.trace_id, self.span_id, self.parent_span_id, self.sampled
        self.__dict__.update(fresh.__dict__)

    def user(self) -> str | None:
        if self.user_id is None and self.user_resolver is not None:
            try:
                return valid_id(self.user_resolver())
            except Exception:
                return None
        return self.user_id

    def current_route(self) -> str | None:
        if self.route is None and self.route_resolver is not None:
            try:
                return self.route_resolver()
            except Exception:
                return None
        return self.route

    @guarded()
    def set_user(self, user: object) -> None:
        """A user id, a mapping with an "id", or None to clear the user (the device stays)."""
        if user is None:
            self.user_id = None
            return
        raw = user.get("id") if isinstance(user, Mapping) else user
        uid = valid_id(raw)
        if uid is None:
            self._say("warn", "set_user", f"set_user ignored an invalid user id: {truncate(label(raw), 60)}")
            return
        self.user_id = uid

    @guarded()
    def set_tag(self, key: object, value: object) -> None:
        if not isinstance(key, str) or not key:
            self._say("warn", "set_tag", "set_tag needs a non-empty string key")
            return
        if len(self.tags) >= 32 and key not in self.tags:
            self._say("warn", "tags", "an error carries at most 32 tags; this one was not set")
            return
        scrub = self._client._scrub
        if scrub.key(key):
            text = FILTERED
        else:
            text = scrub.text(str(value) if isinstance(value, (str, int, float, bool)) else self._client._dumps_value(value), 200)
        self.tags[truncate(key, 32)] = text

    @guarded()
    def set_tags(self, tags: object) -> None:
        if not isinstance(tags, Mapping):
            self._say("warn", "set_tags", "set_tags needs a mapping")
            return
        for key in list(tags.keys()):
            self.set_tag(key, tags[key])

    @guarded()
    def set_context(self, name: object, value: object = None) -> None:
        """set_context("cart", {...}) adds one named block; set_context({...}) merges keys."""
        normalize = self._client._norm.value
        if isinstance(name, Mapping) and value is None:
            self.context.update(self._client._norm.props(name))
        elif isinstance(name, str) and name:
            if value is None:
                self.context.pop(name, None)
            else:
                self.context[truncate(name, 128)] = normalize(value, 2, name)
        else:
            self._say("warn", "set_context", "set_context needs a name and a mapping, or a mapping")

    @guarded()
    def register(self, properties: object) -> None:
        if not isinstance(properties, Mapping):
            self._say("warn", "register", "register needs a mapping of properties")
            return
        self.registered.update(self._client._norm.props(properties))

    @guarded()
    def unregister(self, key: object) -> None:
        if isinstance(key, str):
            self.registered.pop(key, None)
        else:
            self._say("warn", "unregister", "unregister needs a string key")

    @guarded()
    def add_breadcrumb(self, crumb: object) -> None:
        if not isinstance(crumb, Mapping):
            self._say("warn", "breadcrumb", "add_breadcrumb needs a mapping such as {'message': ..., 'category': ...}")
            return
        item: dict[str, Any] = {"timestamp": iso_now()}
        for key in ("type", "category", "message", "level"):
            if isinstance(crumb.get(key), str):
                item[key] = truncate(crumb[key], 1024 + SLACK)
        if crumb.get("data") is not None:
            item["data"] = self._client._raw.props(crumb["data"])
        hook = self._client.options.before_breadcrumb
        if hook is not None:
            try:
                result = hook(item)
            except Exception as error:
                self._say("warn", "before_breadcrumb", f"before_breadcrumb raised and the breadcrumb was dropped: {error!r}")
                return
            if not isinstance(result, dict):
                return
            item = result
        self.breadcrumbs.append(self._client._redact_crumb(item))


class TraceState:
    __slots__ = ("count",)

    def __init__(self) -> None:
        self.count = 0


class Span:
    """A span of our own tracer. Ended spans go to /v1/traces as OTLP when their trace is sampled."""

    def __init__(self, client: Client, name: str, kind: int, trace_id: str, parent_id: str | None,
                 recording: bool, state: TraceState, scope: Scope, attributes: dict[str, Any] | None = None) -> None:
        self._client = client
        self.name = name
        self.kind = kind
        self.trace_id = trace_id
        self.span_id = secrets.token_hex(8)
        self.parent_id = parent_id
        self.recording = recording
        self.state = state
        self.scope = scope
        self.attributes: dict[str, Any] = dict(attributes or {})
        self.start_ns = time.time_ns()
        self._started = time.monotonic_ns()
        self.end_ns: int | None = None
        self.error: str | None = None

    def _say(self, level: str, cause: str, message: str) -> None:
        self._client._say(level, cause, message)

    @property
    def sampled(self) -> bool:
        return self.recording or bool(self.scope.sampled)

    @guarded()
    def set_attribute(self, key: object, value: object) -> None:
        if isinstance(key, str) and key:
            self.attributes[key] = value

    @guarded()
    def set_error(self, message: object = "") -> None:
        text = message if isinstance(message, str) else describe(message) if isinstance(message, BaseException) else label(message)
        self.error = truncate(text, 1024 + SLACK)

    @guarded()
    def end(self) -> None:
        if self.end_ns is None:
            self.end_ns = self.start_ns + time.monotonic_ns() - self._started
            self._client._end_span(self)

    def traceparent(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-{'01' if self.sampled else '00'}"


def iso_now() -> str:
    t = time.time()
    g = time.gmtime(t)
    # strftime allocates 4 KiB a call.
    return f"{g.tm_year:04d}-{g.tm_mon:02d}-{g.tm_mday:02d}T{g.tm_hour:02d}:{g.tm_min:02d}:{g.tm_sec:02d}.{int(t * 1000) % 1000:03d}Z"


def header(headers: object, name: str) -> str | None:
    """A request header as a string, whatever shape the headers come in."""
    if not isinstance(headers, Mapping):
        return None
    try:
        for key in list(headers.keys()):
            if isinstance(key, str) and key.lower().replace("_", "-") in (name, f"http-{name}"):
                value = headers[key]
                if isinstance(value, (list, tuple)):
                    value = ("; " if name == "cookie" else ",").join(v for v in value if isinstance(v, str)) or None
                if isinstance(value, bytes):
                    value = value.decode("latin-1")
                return value if isinstance(value, str) else None
    except Exception:
        return None
    return None


def parse_traceparent(value: str | None) -> tuple[str, str, bool] | None:
    if not value:
        return None
    parts = value.strip().lower().split("-")
    if len(parts) < 4 or len(parts[1]) != 32 or len(parts[2]) != 16 or len(parts[3]) != 2:
        return None
    try:
        if int(parts[1], 16) == 0 or int(parts[2], 16) == 0:
            return None
        flags = int(parts[3], 16)
    except ValueError:
        return None
    return parts[1], parts[2], bool(flags & 1)


def parse_identity(headers: object) -> tuple[str | None, str | None, list[str]]:
    """device and session from baggage, else from the tsl_did and tsl_ses cookies."""
    values: dict[str, str] = {}
    for item in (header(headers, "baggage") or "").split(","):
        key, _, value = item.partition("=")
        key = key.strip()
        if key in ("tasalio.device_id", "tasalio.session_id"):
            values.setdefault(key, urllib.parse.unquote(value.split(";")[0].strip()))
    if "tasalio.device_id" not in values:
        cookies: dict[str, str] = {}
        for item in (header(headers, "cookie") or "").split(";"):
            key, _, value = item.partition("=")
            cookies.setdefault(key.strip(), urllib.parse.unquote(value.strip()))
        if cookies.get("tsl_did"):
            values["tasalio.device_id"] = cookies["tsl_did"]
            if cookies.get("tsl_ses"):
                values.setdefault("tasalio.session_id", cookies["tsl_ses"].split(".")[0])
    problems = []
    device = session = None
    if "tasalio.device_id" in values:
        device = valid_id(values["tasalio.device_id"])
        if device is None:
            problems.append(f"ignored an invalid device id from the request: {truncate(values['tasalio.device_id'], 60)!r}")
    if values.get("tasalio.session_id"):
        session = truncate(values["tasalio.session_id"], 255)
    return device, session, problems


def baggage(scope: Scope) -> str:
    parts = []
    if scope.device_id:
        parts.append("tasalio.device_id=" + urllib.parse.quote(scope.device_id, safe=""))
    if scope.session_id:
        parts.append("tasalio.session_id=" + urllib.parse.quote(scope.session_id, safe=""))
    return ",".join(parts)


def merge_baggage(app: str, ours: str) -> str:
    """The app's baggage members with the SDK's own in place of any tasalio.* ones it carried."""
    kept = [m.strip() for m in app.split(",") if m.strip() and not m.split("=", 1)[0].strip().startswith("tasalio.")]
    return ",".join([*kept, ours])
