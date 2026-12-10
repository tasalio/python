from __future__ import annotations

import dataclasses
import json
import os
import re
from collections.abc import Callable, Mapping
from typing import Any

RELEASE_ENVS = (
    "TASALIO_RELEASE", "VERCEL_GIT_COMMIT_SHA", "CF_PAGES_COMMIT_SHA", "RENDER_GIT_COMMIT", "RAILWAY_GIT_COMMIT_SHA",
    "HEROKU_SLUG_COMMIT", "HEROKU_BUILD_COMMIT", "SOURCE_VERSION", "KAMAL_VERSION", "GITHUB_SHA", "CI_MERGE_REQUEST_SOURCE_BRANCH_SHA",
    "CI_COMMIT_SHA", "BITBUCKET_COMMIT", "CIRCLE_SHA1", "BUILD_SOURCEVERSION", "CODEBUILD_RESOLVED_SOURCE_VERSION",
    "AWS_COMMIT_ID", "BUILDKITE_COMMIT", "DRONE_COMMIT_SHA", "SEMAPHORE_GIT_SHA", "CIRRUS_CHANGE_IN_REPO", "CM_COMMIT",
    "GIT_CLONE_COMMIT_HASH", "TRAVIS_PULL_REQUEST_SHA", "COMMIT_REF", "GIT_COMMIT", "BUILD_VCS_NUMBER",
)
ENV = {
    "key": "TASALIO_KEY", "host": "TASALIO_HOST", "enabled": "TASALIO_ENABLED", "debug": "TASALIO_DEBUG",
    "release": "TASALIO_RELEASE", "environment": "TASALIO_ENVIRONMENT", "service": "TASALIO_SERVICE",
    "traces_sample_rate": "TASALIO_TRACES_SAMPLE_RATE", "handle_signals": "TASALIO_HANDLE_SIGNALS", "log_level": "TASALIO_LOG_LEVEL",
    "max_logs_per_second": "TASALIO_MAX_LOGS_PER_SECOND", "heartbeats": "TASALIO_HEARTBEATS",
}
RATES = ("error_sample_rate", "event_sample_rate", "traces_sample_rate")
HOOKS = ("before_send", "before_track", "before_breadcrumb", "before_send_log", "before_send_span", "transport")
LOG_LEVELS = ("trace", "debug", "info", "warn", "error", "fatal", "off")
ZERO_ALLOWED = ("source_context_lines", "max_logs_per_second")
DEVELOPMENT = ("development", "dev", "local", "test", "testing")
_TEMPLATE = re.compile(r"\$\{?[A-Za-z_][A-Za-z0-9_]*\}?")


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
    max_queue_size: int = 10000
    max_queue_bytes: int = 16 * 1024 * 1024
    max_batch_size: int = 1000
    ca_certs: str | None = None
    request_timeout_ms: int = 10000
    shutdown_timeout_ms: int = 2000
    handle_signals: bool = True
    send_default_pii: bool = False
    redacted_keys: list[Any] = dataclasses.field(default_factory=list)
    redact_values: list[str] = dataclasses.field(default_factory=list)
    redact_env_values: bool = True
    request_headers: list[str] = dataclasses.field(default_factory=list)
    source_context_lines: int = 5
    server_name: str | None = None
    log_level: str = "info"
    max_logs_per_second: int = 1000
    max_errors_per_minute: int = 100
    heartbeats: bool | str | None = None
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
        if name not in given and _env(environ, env):
            given[name] = _from_env(name, _env(environ, env))
    if "release" not in given:
        options.release = _release(environ)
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


def _env(environ: Mapping[str, str], name: str) -> str:
    """The variable's value, or "" when it is empty or an unexpanded template: its own name, $NAME or ${NAME}."""
    value = environ.get(name, "").strip()
    return "" if value == name or _TEMPLATE.fullmatch(value) else value


def _release(environ: Mapping[str, str]) -> str | None:
    for name in RELEASE_ENVS:
        value = (name == "GITHUB_SHA" and _pull_request_head(environ)) or _env(environ, name)
        if value:
            return value
    return None


def _pull_request_head(environ: Mapping[str, str]) -> str:
    # On a pull request GITHUB_SHA is a merge commit no one deployed; the head commit is in the event payload.
    if not environ.get("GITHUB_EVENT_NAME", "").startswith("pull_request"):
        return ""
    try:
        with open(environ.get("GITHUB_EVENT_PATH", ""), encoding="utf-8") as event:
            sha = json.load(event)["pull_request"]["head"]["sha"]
    except (OSError, ValueError, LookupError, TypeError):
        return ""
    return sha if isinstance(sha, str) else ""


def _from_env(name: str, value: str) -> Any:
    default = FIELDS[name].default
    if name == "heartbeats" and value.lower() == "all":
        return "all"
    if isinstance(default, bool) or name == "heartbeats":
        return value.lower() not in ("0", "false", "no", "off")
    if name in RATES or isinstance(default, int):
        try:
            return float(value) if name in RATES else int(value)
        except ValueError:
            return value
    return value.lower() if name == "log_level" else value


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
    if name == "heartbeats":
        return value if value is None or isinstance(value, bool) or value == "all" else _BAD
    if name == "log_level":
        value = "warn" if value == "warning" else value
        return value if value in LOG_LEVELS else _BAD
    if isinstance(default, bool):
        return value if isinstance(value, bool) else _BAD
    if isinstance(default, int):
        return value if isinstance(value, int) and not isinstance(value, bool) and value >= (0 if name in ZERO_ALLOWED else 1) else _BAD
    if name in NULLABLE or isinstance(default, str):
        if value is None and name in NULLABLE:
            return None
        return value if isinstance(value, str) and value else _BAD
    if FIELDS[name].default_factory is list:
        if isinstance(value, (list, tuple)):
            return [v for v in value if v is not None]
        return _BAD
    return value


NULLABLE = ("key", "release", "service", "ca_certs", "server_name")
