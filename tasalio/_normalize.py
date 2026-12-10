from __future__ import annotations

import datetime
import decimal
import functools
import json
import math
import re
import urllib.parse
import uuid
from collections.abc import Iterable, Mapping
from typing import Any

MAX_STRING_BYTES = 255
MAX_DEPTH = 3
MAX_PROPERTIES = 255
MAX_NODES = 10_000
FILTERED = "[Filtered]"
UNREADABLE = "[Unreadable]"
CIRCULAR = "[Circular]"

SENSITIVE = (
    "password", "passwd", "pwd", "secret", "token", "auth", "authorization", "api key", "apikey", "private key", "jwt",
    "bearer", "session", "session id", "sessionid", "sid", "cookie", "set cookie", "csrf", "xsrf", "credential",
    "credentials", "card number", "cvv", "ssn", "iban",
)
BLOCKED_IDS = frozenset((
    "anonymous", "guest", "distinct_id", "distinctid", "device_id", "deviceid", "user_id", "userid",
    "id", "undefined", "null", "nan", "none", "true", "false", "0", "[object object]",
))
RESERVED_TRAITS = ("$email", "$name", "$username", "$avatar", "$created")
TRAIT_ALIASES = {
    "email": "$email", "name": "$name", "username": "$username", "avatar": "$avatar",
    "created": "$created", "createdat": "$created",
}


def truncate(text: str, max_bytes: int) -> str:
    raw = text.encode("utf-8", "replace")
    return raw[:max_bytes].decode("utf-8", "ignore") if len(raw) > max_bytes else raw.decode("utf-8")


def words(key: str) -> list[str]:
    return re.sub(r"([a-z0-9])([A-Z])|([A-Z])([A-Z][a-z])", r"\1\3 \2\4", key).lower().replace("_", " ").replace("-", " ").replace(".", " ").split()


def is_sensitive(key: str, extra: Iterable[str] = ()) -> bool:
    return _sensitive(key, tuple(w for w in extra if isinstance(w, str)))


@functools.lru_cache(maxsize=4096)
def _sensitive(key: str, extra: tuple[str, ...]) -> bool:
    found = words(key)
    for entry in (*SENSITIVE, *extra):
        run = words(entry)
        if run and any(found[i:i + len(run)] == run for i in range(len(found) - len(run) + 1)):
            return True
    return False


SAFE_HEADERS = frozenset(("accept", "accept-language", "content-length", "content-type", "host", "referer", "user-agent"))
SECRET_HEADER = re.compile("auth|token|secret|password|passwd|pwd|key|jwt|bearer|sso|saml|csrf|xsrf|credential|session|sid|identity|signature|cookie")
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


def request_headers(headers: Mapping[str, object], pii: bool, redacted: Iterable[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for key, value in headers.items():
        name = key.lower()
        if len(out) >= 50 or not isinstance(value, str) or not (pii or name in SAFE_HEADERS):
            continue
        if SECRET_HEADER.search(name) or is_sensitive(name, redacted):
            value = FILTERED
        out[key] = truncate(reduce_url(value) if name == "referer" else value, 1024)
    return out


def valid_id(value: object) -> str | None:
    """A user or device id as the server accepts it, or None."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return None
    text = str(value).strip()
    if not text or text.lower() in BLOCKED_IDS or len(text.encode("utf-8", "replace")) > 255:
        return None
    return truncate(text, 255)


class Normalizer:
    """A bounded, JSON-safe copy of whatever the app hands over. Never raises."""

    def __init__(self, redacted: Iterable[str] = (), max_string: int = MAX_STRING_BYTES, max_depth: int = MAX_DEPTH,
                 keep: frozenset[str] = frozenset()) -> None:
        self.redacted = [w for w in redacted if isinstance(w, str) and w]
        self.max_string = max_string
        self.max_depth = max_depth
        self.keep = keep

    def props(self, value: object, limit: int = MAX_PROPERTIES) -> dict[str, Any]:
        out: dict[str, Any] = {}
        budget = [MAX_NODES]
        for key, read in _items(value):
            if len(out) >= limit:
                break
            out[key] = self._visit("" if key in self.keep else key, read, 1, set(), budget)
        return out

    def value(self, value: object, depth: int = 1, key: str = "") -> Any:
        return self._visit(key, lambda: value, depth, set(), [MAX_NODES])

    def _visit(self, key: str, read: Any, depth: int, path: set[int], budget: list[int]) -> Any:
        try:
            if key and is_sensitive(key, self.redacted):
                return FILTERED
            return self._shape(read(), depth, path, budget)
        except Exception:
            return UNREADABLE

    def _shape(self, value: Any, depth: int, path: set[int], budget: list[int]) -> Any:
        budget[0] -= 1
        if value is None or isinstance(value, bool):
            return value
        if isinstance(value, str):
            return truncate(value, self.max_string)
        if isinstance(value, int):
            return value if -(2**63) <= value < 2**63 else str(value)
        if isinstance(value, float):
            return value if math.isfinite(value) else None
        if isinstance(value, (datetime.datetime, datetime.date)):
            return value.isoformat()
        if type(value) in (decimal.Decimal, uuid.UUID):
            return str(value)
        if isinstance(value, BaseException):
            return truncate(f"{type(value).__name__}: {value}", self.max_string)
        if isinstance(value, (Mapping, list, tuple, set, frozenset)):
            if id(value) in path:
                return CIRCULAR
            if depth >= self.max_depth or budget[0] <= 0:
                return f"[{type(value).__name__}]"
            path.add(id(value))
            try:
                if isinstance(value, Mapping):
                    out: dict[str, Any] = {}
                    for k, read in _items(value):
                        if budget[0] <= 0:
                            break
                        out[k] = self._visit(k, read, depth + 1, path, budget)
                    return out
                items: list[Any] = []
                for item in value:
                    if budget[0] <= 0 or len(items) >= 1000:
                        break
                    items.append(self._visit("", lambda item=item: item, depth + 1, path, budget))
                return items
            finally:
                path.discard(id(value))
        # repr() and str() are app code: a QuerySet runs SQL, a request repr carries its query string.
        return f"[{type(value).__name__}]"


def _items(value: object) -> list[tuple[str, Any]]:
    if not isinstance(value, Mapping):
        return []
    try:
        keys = list(value.keys())[:MAX_NODES]
    except Exception:
        return []
    return [(truncate(_key(k), 128), lambda k=k: value[k]) for k in keys]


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
                 redacted: Iterable[str] = ()) -> tuple[dict[str, Any], dict[str, Any], list[str], list[dict[str, str]]]:
    drops: list[dict[str, str]] = []
    budget = [100]
    sets = _trait_map(set_, budget, drops, redacted)
    once = _trait_map(set_once, budget, drops, redacted)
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


def _trait_map(value: object, budget: list[int], drops: list[dict[str, str]], redacted: Iterable[str]) -> dict[str, Any]:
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
            out[key] = FILTERED if is_sensitive(key, redacted) else item
    return out
