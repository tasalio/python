"""Celery: call tasalio.celery.setup() where the Celery app is made.

Each task runs in its own scope, continuing the trace and identity of whatever queued it, with a
CONSUMER span. A failed task is captured with mechanism "job", unless the task lists the exception in
`throws` as an expected failure. A worker sends what is queued after each task.

A beat entry reports to a heartbeat when its options name one, by handle or by token:
{"options": {"headers": {"tasalio_heartbeat": "nightly-sync"}}}. Beat sends the entry's schedule with each start, which
creates the heartbeat or keeps it up to date. With heartbeats="all" in the client's options every entry of beat_schedule
checks in too, named after the entry. An entry that runs more often than once a minute never checks in.
"""
from __future__ import annotations

import datetime
import time
from typing import Any

from ._client import Client, Unit
from ._errors import describe
from ._schedule import MINUTE, cron, handle

__all__ = ["setup"]

CARRIED = ("tasalio_trace", "tasalio_baggage", "tasalio_user")
CRON_FIELDS = ("minute", "hour", "day_of_month", "month_of_year", "day_of_week")
_units: dict[str, tuple[Unit, str | None, float]] = {}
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
    signals.beat_init.connect(_beat, weak=False, dispatch_uid="tasalio")


def _get() -> Client:
    from . import _ensure

    return _client or _ensure()


def _header(request: Any, name: str) -> Any:
    return getattr(request, name, None) or (getattr(request, "headers", None) or {}).get(name)


def _publish(sender: Any = None, headers: dict[str, Any] | None = None, **extra: Any) -> None:
    try:
        if headers is not None:
            headers.update(_get()._carried())
    except Exception:
        pass


def _prerun(task_id: str | None = None, task: Any = None, **extra: Any) -> None:
    try:
        client = _get()
        if not client._active or task is None or task_id is None:
            return
        request = task.request
        queue = (getattr(request, "delivery_info", None) or {}).get("routing_key")
        # An eager task is never published, so it takes the trace and identity of the code that called it, which it runs inside.
        caller = client._carried() if getattr(request, "is_eager", False) else {}
        unit = client._begin_job({name: _header(request, name) or caller.get(name) for name in CARRIED}, task.name, "celery", queue)
        unit.scope.context["celery"] = {"task": task.name, "id": task_id, "retries": getattr(request, "retries", 0)}
        heartbeat = _header(request, "tasalio_heartbeat")
        heartbeat = heartbeat if isinstance(heartbeat, str) and heartbeat else None
        _units[task_id] = (unit, heartbeat, time.monotonic())
        if heartbeat:
            monitor = _header(request, "tasalio_monitor")
            client.check_in(heartbeat, "start", {"run_id": task_id, "monitor": monitor if isinstance(monitor, dict) else None})
    except Exception:
        pass


def _failure(sender: Any = None, task_id: str | None = None, exception: BaseException | None = None, **extra: Any) -> None:
    try:
        found = _units.get(task_id or "")
        if exception is None or found is None:
            return
        unit, heartbeat, since = found
        unit.span.set_error(describe(exception))
        if not isinstance(exception, tuple(getattr(sender, "throws", None) or ())):
            unit.client._capture(exception, None, {"mechanism": "job", "handled": False})
        if heartbeat:
            unit.client.check_in(heartbeat, "fail", {"run_id": task_id, "duration_ms": (time.monotonic() - since) * 1000,
                                                     "output": f"{type(exception).__qualname__}: {describe(exception)}"})
    except Exception:
        pass


def _postrun(task_id: str | None = None, task: Any = None, state: str | None = None, **extra: Any) -> None:
    try:
        found = _units.pop(task_id or "", None)
        if found is None:
            return
        unit, heartbeat, since = found
        unit.finish()
        if heartbeat and state == "SUCCESS":
            unit.client.check_in(heartbeat, "ok", {"run_id": task_id, "duration_ms": (time.monotonic() - since) * 1000})
        # A worker child can end without an exit hook (max_tasks_per_child), so each task sends what it queued. A task
        # run eagerly is part of whatever called it, and never makes that wait on the network.
        if not getattr(getattr(task, "request", None), "is_eager", False):
            unit.client._flush_job()
    except Exception:
        pass


def _shutdown(**extra: Any) -> None:
    try:
        _get().close()
    except Exception:
        pass


def _beat(sender: Any = None, **extra: Any) -> None:
    """When beat starts: each entry that names a heartbeat, or with heartbeats="all" every entry, sends its schedule with its starts."""
    try:
        client, app, entries = _get(), sender.app, sender.scheduler.schedule
        names = list(app.conf.beat_schedule or ())
    except Exception:
        return
    for name in names:
        try:
            entry = entries[name]
            named = (entry.options.get("headers") or {}).get("tasalio_heartbeat")
            monitor = _monitor(entry.schedule, str(app.timezone))
            if monitor is None or not (named or client.options.heartbeats == "all"):
                continue
            if monitor.get("interval_seconds", MINUTE) < MINUTE:
                (entry.options.get("headers") or {}).pop("tasalio_heartbeat", None)
                client._say("warn", f"heartbeat:{name}", f"beat entry {name!r} runs more often than once a minute, which no heartbeat follows; "
                                                         "it does not check in")
                continue
            headers = entry.options.setdefault("headers", {})
            headers.setdefault("tasalio_heartbeat", handle(name))
            headers.setdefault("tasalio_monitor", {"name": name, **monitor})
        except Exception:
            continue


def _monitor(schedule: Any, timezone: str) -> dict[str, Any] | None:
    """A beat schedule as a monitor config: a crontab is a cron expression in the app's timezone, an interval its seconds."""
    from celery.schedules import crontab

    if isinstance(schedule, crontab):
        return {"schedule": cron(*(getattr(schedule, field) for field in CRON_FIELDS)), "timezone": timezone}
    every = getattr(schedule, "run_every", None)
    return {"interval_seconds": int(every.total_seconds())} if isinstance(every, datetime.timedelta) else None
