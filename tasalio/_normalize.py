from __future__ import annotations

import datetime
import decimal
import json
import math
import re
import urllib.parse
import uuid
from collections.abc import Iterable, Mapping
from typing import Any

from ._redact import FILTERED, SLACK, Scrubber, truncate

MAX_STRING_BYTES = 255
MAX_DEPTH = 3
MAX_PROPERTIES = 255
MAX_NODES = 10_000
UNREADABLE = "[Unreadable]"
CIRCULAR = "[Circular]"

BLOCKED_IDS = frozenset((
    "anonymous", "guest", "distinct_id", "distinctid", "device_id", "deviceid", "user_id", "userid",
    "id", "undefined", "null", "nan", "none", "true", "false", "0", "[object object]",
))
RESERVED_TRAITS = ("$email", "$name", "$username", "$avatar", "$created")
TRAIT_ALIASES = {
    "email": "$email", "name": "$name", "username": "$username", "avatar": "$avatar",
    "created": "$created", "createdat": "$created",
}


SAFE_HEADERS = frozenset(("accept", "accept-language", "content-length", "content-type", "host", "referer", "user-agent"))
SECRET_HEADER = re.compile("auth|token|secret|password|passwd|pwd|key|jwt|bearer|sso|saml|csrf|xsrf|credential|session|sid|identity|signature|cookie")
IP_HEADER = re.compile(r"forwarded|(?:^|-)ip$")
ID_SEGMENT = re.compile(r"[0-9]+|.*@.*|(?=.{16}).*[0-9].*|(?=.{16})[0-9a-fA-F-]+", re.S)


def reduce_path(path: str) -> str:
    path = re.split("[?#]", path, maxsplit=1)[0]
    return "/".join("*" if ID_SEGMENT.fullmatch(urllib.parse.unquote(s)) else s for s in path.split("/"))


def reduce_url(url: str) -> str:
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        return ""
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc.rpartition("@")[2], reduce_path(parts.path), "", ""))


SPAN_URLS = {"url.full": reduce_url, "http.url": reduce_url, "url.path": reduce_path, "http.target": reduce_path}


def reduce_span_urls(attributes: object) -> object:
    """A span's URL attributes reduced, whoever made the span (spec section 19.5)."""
    if not isinstance(attributes, Mapping):
        return attributes
    return {k: SPAN_URLS[k](v) if k in SPAN_URLS and isinstance(v, str) else v for k, v in attributes.items()}


def request_headers(headers: Mapping[str, object], pii: bool, scrub: Scrubber, extra: Iterable[object] = ()) -> dict[str, str]:
    """The headers of an incoming request that may leave: the seven safe ones and `extra`, or all of them with pii."""
    allowed = SAFE_HEADERS.union(name.lower() for name in extra if isinstance(name, str))
    out: dict[str, str] = {}
    for key, value in headers.items():
        name = key.lower()
        if len(out) >= 50 or not isinstance(value, str) or not (pii or (name in allowed and not IP_HEADER.search(name))):
            continue
        if SECRET_HEADER.search(name) or scrub.key(name):
            value = FILTERED
        out[key] = scrub.text(reduce_url(value) if name == "referer" else value, 1024)
    return out


CONTAINERS = frozenset((dict, list, tuple, set, frozenset))
REQUEST_TYPES = frozenset(("HttpRequest", "Request"))
# Where each framework keeps the matched route, and the attribute of it that holds the template.
ROUTES = (("route", "path"), ("url_rule", "rule"), ("resolver_match", "route"))


def request_line(value: object) -> str | None:
    """A framework's request object as its method and route, "GET /users/{id}", or None when value is not one.

    Read from what the instance already holds, never through a property: Django and Werkzeug keep the method, the path
    and the match on the request, Starlette in its ASGI scope. Without a match the path stands in, reduced.
    """
    try:
        if REQUEST_TYPES.isdisjoint(kind.__name__ for kind in type(value).__mro__):
            return None
        found = vars(value)
        data = found["scope"] if type(found.get("scope")) is dict else found
        method, path = data.get("method"), data.get("path")
        if type(method) is not str or type(path) is not str:
            return None
        for key, name in ROUTES:
            match = data.get(key)
            template = match if type(match) is str else vars(match).get(name) if match is not None else None
            if type(template) is str and template:
                return f"{method} /{template.lstrip('^/')}"
        return f"{method} {reduce_path(path)}"
    except Exception:
        return None


def valid_id(value: object) -> str | None:
    """A user or device id as the server accepts it, or None."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return None
    text = str(value).strip()
    if not text or text.lower() in BLOCKED_IDS or len(text.encode("utf-8", "replace")) > 255:
        return None
    return truncate(text, 255)


class Normalizer:
    """A bounded, JSON-safe copy of whatever the app hands over. Never raises.

    With a scrubber the copy is what may be sent: values under secret keys filtered, strings redacted and cut.
    Without one it is what a before-send hook sees, cut with room to spare so redaction after the hook finds
    a secret that straddles the limit.
    """

    def __init__(self, scrub: Scrubber | None = None, max_string: int = MAX_STRING_BYTES, max_depth: int = MAX_DEPTH,
                 keep: frozenset[str] = frozenset(), long: Mapping[str, int] | None = None, max_key: int = 128) -> None:
        self.scrub = scrub
        self.max_string = max_string
        self.max_depth = max_depth
        self.keep = keep
        self.long = long or {}
        self.max_key = max_key

    def text(self, value: str, limit: int | None = None) -> str:
        limit = self.max_string if limit is None else limit
        return self.scrub.text(value, limit) if self.scrub is not None else truncate(value, limit + SLACK)

    def props(self, value: object, limit: int = MAX_PROPERTIES) -> dict[str, Any]:
        out: dict[str, Any] = {}
        budget = [MAX_NODES]
        for key, read in _items(value, self.max_key):
            if len(out) >= limit:
                break
            out[key] = self._visit("" if key in self.keep else key, read, 1, set(), budget, self.long.get(key, self.max_string))
        return out

    def value(self, value: object, depth: int = 1, key: str = "") -> Any:
        return self._visit(key, lambda: value, depth, set(), [MAX_NODES], self.max_string)

    def _visit(self, key: str, read: Any, depth: int, path: set[int], budget: list[int], cut: int) -> Any:
        try:
            if key and self.scrub is not None and self.scrub.key(key):
                return FILTERED
            return self._shape(read(), depth, path, budget, cut)
        except Exception:
            return UNREADABLE

    def _shape(self, value: Any, depth: int, path: set[int], budget: list[int], cut: int) -> Any:
        budget[0] -= 1
        if value is None or isinstance(value, bool):
            return value
        if isinstance(value, str):
            return self.text(value, cut)
        if isinstance(value, int):
            return value if -(2**63) <= value < 2**63 else str(value)
        if isinstance(value, float):
            return value if math.isfinite(value) else None
        if isinstance(value, (datetime.datetime, datetime.date)):
            return value.isoformat()
        if type(value) in (decimal.Decimal, uuid.UUID):
            return str(value)
        if isinstance(value, BaseException):
            return self.text(f"{type(value).__name__}: {value}", cut)
        if type(value) not in CONTAINERS:
            # Before the maps: a Starlette request is a Mapping over its ASGI scope, the client's address included.
            request = request_line(value)
            if request:
                return self.text(request, cut)
        if isinstance(value, (Mapping, list, tuple, set, frozenset)):
            if id(value) in path:
                return CIRCULAR
            if depth >= self.max_depth or budget[0] <= 0:
                return f"[{type(value).__name__}]"
            path.add(id(value))
            try:
                if isinstance(value, Mapping):
                    out: dict[str, Any] = {}
                    for k, read in _items(value, self.max_key):
                        if budget[0] <= 0:
                            break
                        out[k] = self._visit(k, read, depth + 1, path, budget, cut)
                    return out
                items: list[Any] = []
                for item in value:
                    if budget[0] <= 0 or len(items) >= 1000:
                        break
                    items.append(self._visit("", lambda item=item: item, depth + 1, path, budget, cut))
                return items
            finally:
                path.discard(id(value))
        # repr() and str() are app code: a QuerySet runs SQL, a request repr carries its query string.
        return f"[{type(value).__name__}]"


def _items(value: object, max_key: int = 128) -> list[tuple[str, Any]]:
    if not isinstance(value, Mapping):
        return []
    try:
        keys = list(value.keys())[:MAX_NODES]
    except Exception:
        return []
    return [(truncate(_key(k), max_key), lambda k=k: value[k]) for k in keys]


def _key(key: object) -> str:
    return key if isinstance(key, str) else label(key)


def label(value: object) -> str:
    """A builtin scalar's repr, else its type name: repr() of anything else is app code."""
    return repr(value) if type(value) in (str, int, float, bool, type(None)) else f"[{type(value).__name__}]"


def dumps(value: object) -> str:
    """Strict JSON: anything a hook left unserialisable raises here, and costs only that record."""
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def fnv1a(unit: str) -> float:
    h = 0x811C9DC5
    for byte in unit.encode("utf-8", "surrogatepass"):
        h = ((h ^ byte) * 0x01000193) & 0xFFFFFFFF
    return h / 0xFFFFFFFF


def parse_traits(set_: object, set_once: object, unset: object,
                 scrub: Scrubber | None = None) -> tuple[dict[str, Any], dict[str, Any], list[str], list[dict[str, str]]]:
    drops: list[dict[str, str]] = []
    budget = [100]
    sets = _trait_map(set_, budget, drops, scrub)
    once = _trait_map(set_once, budget, drops, scrub)
    unsets: list[str] = []
    if isinstance(unset, (list, tuple)):
        for key in unset:
            if not isinstance(key, str) or not key:
                drops.append({"key": "", "code": "invalid_type"})
            elif budget[0] > 0:
                budget[0] -= 1
                unsets.append(_canonical(key) or key)
    for key in list(once):
        if key in sets:
            del once[key]
            drops.append({"key": key, "code": "conflicting_op"})
    for key in list(unsets):
        if key in sets or key in once:
            unsets.remove(key)
            drops.append({"key": key, "code": "conflicting_op"})
    return sets, once, unsets, drops


def _canonical(key: str) -> str | None:
    if key.startswith("$"):
        return key if key in RESERVED_TRAITS else None
    return TRAIT_ALIASES.get(key.lower().replace("_", ""), key)


def _trait_map(value: object, budget: list[int], drops: list[dict[str, str]], scrub: Scrubber | None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for raw, read in _items(value):
        key = _canonical(raw)
        try:
            item = read()
        except Exception:
            item = None
        scalar = isinstance(item, (bool, str)) or (isinstance(item, (int, float)) and math.isfinite(item))
        code = (
            "reserved_key" if key is None
            else "key_too_large" if len(key.encode("utf-8", "replace")) > 128
            else "invalid_type" if not scalar
            else "value_too_large" if isinstance(item, str) and len(item.encode("utf-8", "replace")) > 255
            else "too_many_keys" if budget[0] <= 0
            else None
        )
        if code or key is None:
            drops.append({"key": raw, "code": code or "reserved_key"})
        else:
            budget[0] -= 1
            if scrub is not None:
                item = FILTERED if scrub.key(key) else scrub.text(item, 255) if isinstance(item, str) else item
            out[key] = item
    return out
