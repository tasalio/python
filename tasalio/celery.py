"""Celery: call tasalio.celery.setup() where the Celery app is made.

Each task runs in its own scope, continuing the trace and identity of whatever queued it, with a
CONSUMER span. A failed task is captured with mechanism "job", unless the task lists the exception in
`throws` as an expected failure. A beat entry reports to a heartbeat
when its options carry the token: {"options": {"headers": {"tasalio_heartbeat": "<token>"}}}.
"""
from __future__ import annotations

from typing import Any

from ._client import Client, Unit
from ._errors import describe
from ._normalize import valid_id
from ._scope import CONSUMER, baggage

__all__ = ["setup"]

_units: dict[str, tuple[Unit, str | None]] = {}
_client: Client | None = None


def setup(client: Client | None = None) -> None:
    from celery import signals

    global _client
    _client = client
    signals.before_task_publish.connect(_publish, weak=False, dispatch_uid="tasalio")
    signals.task_prerun.connect(_prerun, weak=False, dispatch_uid="tasalio")
    signals.task_failure.connect(_failure, weak=False, dispatch_uid="tasalio")
    signals.task_postrun.connect(_postrun, weak=False, dispatch_uid="tasalio")
    signals.worker_process_shutdown.connect(_shutdown, weak=False, dispatch_uid="tasalio")


def _get() -> Client:
    from . import _ensure

    return _client or _ensure()


def _header(request: Any, name: str) -> str | None:
    value = getattr(request, name, None) or (getattr(request, "headers", None) or {}).get(name)
    return value if isinstance(value, str) and value else None


def _publish(sender: Any = None, headers: dict[str, Any] | None = None, **extra: Any) -> None:
    try:
        client = _get()
        scope = client._scope_var.get()
        if headers is None or not client._active or scope is None:
            return
        span = client._span_var.get()
        if span is not None:
            headers["tasalio_trace"] = span.traceparent()
        elif scope.trace_id and scope.span_id:
            headers["tasalio_trace"] = f"00-{scope.trace_id}-{scope.span_id}-{'01' if scope.sampled else '00'}"
        identity = baggage(scope)
        if identity:
            headers["tasalio_baggage"] = identity
        user = scope.user()
        if user:
            headers["tasalio_user"] = user
    except Exception:
        pass


def _prerun(task_id: str | None = None, task: Any = None, **extra: Any) -> None:
    try:
        client = _get()
        if not client._active or task is None or task_id is None:
            return
        request = task.request
        queue = (getattr(request, "delivery_info", None) or {}).get("routing_key")
        headers = {"traceparent": _header(request, "tasalio_trace"), "baggage": _header(request, "tasalio_baggage")}
        unit = client._begin({k: v for k, v in headers.items() if v}, task.name, CONSUMER,
                            {"messaging.system": "celery", "messaging.destination.name": queue})
        unit.scope.user_id = valid_id(_header(request, "tasalio_user"))
        unit.scope.context["celery"] = {"task": task.name, "id": task_id, "retries": getattr(request, "retries", 0)}
        heartbeat = _header(request, "tasalio_heartbeat")
        _units[task_id] = (unit, heartbeat)
        if heartbeat:
            client.check_in(heartbeat, "start", task_id)
    except Exception:
        pass


def _failure(sender: Any = None, task_id: str | None = None, exception: BaseException | None = None, **extra: Any) -> None:
    try:
        found = _units.get(task_id or "")
        if exception is None or found is None:
            return
        unit, heartbeat = found
        unit.span.set_error(describe(exception))
        if not isinstance(exception, tuple(getattr(sender, "throws", None) or ())):
            unit.client._capture(exception, None, {"mechanism": "job", "handled": False})
        if heartbeat:
            unit.client.check_in(heartbeat, "fail", task_id, f"{type(exception).__qualname__}: {describe(exception)}")
    except Exception:
        pass


def _postrun(task_id: str | None = None, state: str | None = None, **extra: Any) -> None:
    try:
        found = _units.pop(task_id or "", None)
        if found is None:
            return
        unit, heartbeat = found
        unit.finish()
        if heartbeat and state == "SUCCESS":
            unit.client.check_in(heartbeat, "ok", task_id)
    except Exception:
        pass


def _shutdown(**extra: Any) -> None:
    try:
        _get().close()
    except Exception:
        pass
