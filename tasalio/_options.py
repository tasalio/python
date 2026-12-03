from __future__ import annotations

import dataclasses
import os
from collections.abc import Callable, Mapping
from typing import Any

RELEASE_ENVS = (
    "TASALIO_RELEASE", "VERCEL_GIT_COMMIT_SHA", "CF_PAGES_COMMIT_SHA", "RENDER_GIT_COMMIT", "RAILWAY_GIT_COMMIT_SHA",
    "FLY_IMAGE_REF", "HEROKU_SLUG_COMMIT", "GITHUB_SHA", "CI_COMMIT_SHA", "SOURCE_VERSION", "K_REVISION",
)
ENV = {
    "key": "TASALIO_KEY", "host": "TASALIO_HOST", "enabled": "TASALIO_ENABLED", "debug": "TASALIO_DEBUG",
    "release": "TASALIO_RELEASE", "environment": "TASALIO_ENVIRONMENT", "service": "TASALIO_SERVICE",
    "traces_sample_rate": "TASALIO_TRACES_SAMPLE_RATE",
}
RATES = ("error_sample_rate", "event_sample_rate", "traces_sample_rate")
HOOKS = ("before_send", "before_track", "before_breadcrumb", "before_send_log", "before_send_span", "transport")


@dataclasses.dataclass
class Options:
    key: str | None = None
    host: str = "https://in.tasalio.com"
    enabled: bool = True
    debug: bool = False
    release: str | None = None
    environment: str = "production"
    service: str | None = None
    errors: bool = True
    events: bool = True
    logs: bool = True
    traces: bool = True
    error_sample_rate: float = 1.0
    event_sample_rate: float = 1.0
    traces_sample_rate: float = 1.0
    flush_at: int = 100
    flush_interval_ms: int = 5000
    max_queue_size: int = 1000
    ca_certs: str | None = None
    request_timeout_ms: int = 10000
    shutdown_timeout_ms: int = 2000
    send_default_pii: bool = False
    redacted_keys: list[str] = dataclasses.field(default_factory=list)
    ignore_errors: list[Any] = dataclasses.field(default_factory=list)
    before_send: Callable[[dict[str, Any]], Any] | None = None
    before_track: Callable[[dict[str, Any]], Any] | None = None
    before_breadcrumb: Callable[[dict[str, Any]], Any] | None = None
    before_send_log: Callable[[dict[str, Any]], Any] | None = None
    before_send_span: Callable[[dict[str, Any]], Any] | None = None
    integrations: list[Any] = dataclasses.field(default_factory=list)
    default_integrations: bool = True
    disabled_integrations: list[str] = dataclasses.field(default_factory=list)
    trace_propagation_targets: list[Any] = dataclasses.field(default_factory=list)
    logger: Any = None
    transport: Callable[..., Any] | None = None
    initial_scope: dict[str, Any] | None = None


FIELDS = {f.name: f for f in dataclasses.fields(Options)}


def parse(raw: object, environ: Mapping[str, str] = os.environ) -> tuple[Options, set[str], list[str]]:
    """Options from code over env over defaults. Never raises: problems come back as messages."""
    options = Options()
    problems: list[str] = []
    given: dict[str, Any] = {}
    if isinstance(raw, Mapping):
        for name in list(raw.keys()):
            if name in FIELDS:
                given[name] = raw[name]
            else:
                problems.append(f"unknown option {name!r} was ignored")
    elif raw is not None:
        problems.append("options must be keyword arguments or a mapping; using the defaults")
    for name, env in ENV.items():
        if name not in given and environ.get(env, "").strip():
            given[name] = _from_env(name, environ[env].strip())
    if "release" not in given:
        options.release = next((environ[e] for e in RELEASE_ENVS if environ.get(e)), None)
    explicit = set()
    for name, value in given.items():
        checked = _check(name, value)
        if checked is _BAD:
            problems.append(f"option {name!r} has the wrong type ({type(value).__name__}); using the default")
            continue
        setattr(options, name, checked)
        explicit.add(name)
    return options, explicit, problems


_BAD = object()


def _from_env(name: str, value: str) -> Any:
    default = FIELDS[name].default
    if isinstance(default, bool):
        return value.lower() not in ("0", "false", "no", "off")
    if name in RATES:
        try:
            return float(value)
        except ValueError:
            return value
    return value


def _check(name: str, value: Any) -> Any:
    default = FIELDS[name].default
    if name in RATES:
        ok = isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 1
        return float(value) if ok else _BAD
    if name in HOOKS:
        return value if value is None or callable(value) else _BAD
    if name == "logger":
        return value if value is None or callable(getattr(value, "warning", None)) else _BAD
    if name == "initial_scope":
        return dict(value) if isinstance(value, Mapping) else _BAD
    if isinstance(default, bool):
        return value if isinstance(value, bool) else _BAD
    if isinstance(default, int):
        return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else _BAD
    if name in ("key", "release", "service", "ca_certs") or isinstance(default, str):
        if value is None and name in ("key", "release", "service", "ca_certs"):
            return None
        return value if isinstance(value, str) and value else _BAD
    if FIELDS[name].default_factory is list:
        if isinstance(value, (list, tuple)):
            return [v for v in value if v is not None]
        return _BAD
    return value
