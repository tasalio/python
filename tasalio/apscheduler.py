"""APScheduler 3: call tasalio.apscheduler.setup(scheduler) once the scheduler is made.

A job reports to a heartbeat when its function names one:

    @tasalio.apscheduler.heartbeat("nightly-sync")
    def sync(): ...

Each run sends a start, carrying the job's cron or interval trigger as the heartbeat's schedule, which creates the
heartbeat or keeps it up to date, then ok, or fail with the error's type and message; the error is captured with
mechanism "job". With heartbeats="all" in the client's options every job with a cron or interval trigger checks in too,
named after the job. A job that runs more often than once a minute never checks in. Each run is a unit of work of its
own, with a fresh trace.
"""
from __future__ import annotations

import threading
import time
import uuid
import weakref
from collections.abc import Callable
from typing import Any, TypeVar

from ._client import Client, Unit
from ._errors import describe
from ._schedule import MINUTE, cron, handle
from ._scope import INTERNAL

__all__ = ["heartbeat", "setup"]

F = TypeVar("F", bound=Callable[..., Any])
MARK = "tasalio_heartbeat"
CRON_FIELDS = ("minute", "hour", "day", "month", "day_of_week")
JOB = {"mechanism": "job", "handled": False}
# The event id a run's error was captured under, for the fail check-in the listener sends once the run has ended.
EVENT = "__tasalio_event__"
_hooked: weakref.WeakSet[Any] = weakref.WeakSet()


def heartbeat(name: str) -> Callable[[F], F]:
    """Names the heartbeat the jobs that run this function report to."""

    def mark(fn: F) -> F:
        setattr(fn, MARK, name)
        return fn

    return mark


def setup(scheduler: Any, client: Client | None = None) -> None:
    from apscheduler.events import EVENT_EXECUTOR_ADDED, EVENT_JOB_ERROR, EVENT_JOB_EXECUTED, EVENT_JOB_SUBMITTED

    if scheduler in _hooked:
        return
    _hooked.add(scheduler)
    # A run between its two events: once started, the run (None when the job has no heartbeat); or its finish, when that
    # came first, which a short job's does.
    runs: dict[tuple[str, Any], Any] = {}
    warned: set[str] = set()
    lock = threading.Lock()

    def plan(c: Client, job: Any) -> tuple[str, dict[str, Any] | None] | None:
        """The handle a job checks in to and the monitor config its start carries, or None for a job with no heartbeat."""
        named = getattr(job.func, MARK, None)
        target = named if isinstance(named, str) and named else handle(job.name) if c.options.heartbeats == "all" else None
        if not target:
            return None
        monitor, often = _monitor(job.trigger)
        if often:
            if job.id not in warned:
                warned.add(job.id)
                c._say("warn", f"heartbeat:{job.id}", f"job {job.name!r} runs more often than once a minute, which no heartbeat follows; "
                                                      "it does not check in")
            return None
        if monitor is None and target is not named:
            return None
        return target, {"name": job.name, **monitor} if monitor else None

    def finish(c: Client, target: str, run: str, since: float | None, event: Any) -> None:
        options: dict[str, Any] = {"run_id": run, "duration_ms": (time.monotonic() - since) * 1000 if since is not None else None}
        error = event.exception
        if error is not None:
            options["output"] = f"{type(error).__qualname__}: {describe(error)}"
            if isinstance(error, Exception):
                options["event_id"] = getattr(error, EVENT, "") or c._capture(error, None, JOB) or None
        c.check_in(target, "ok" if event.code == EVENT_JOB_EXECUTED else "fail", options)

    def submitted(c: Client, event: Any) -> None:
        # The job is looked up outside the lock: a finish arriving from the executor must never wait on the job stores,
        # which a scheduler shutting down holds until its executors are done.
        job = scheduler.get_job(event.job_id, event.jobstore)
        found = None if job is None else plan(c, job)
        for at in event.scheduled_run_times:
            key = (event.job_id, at)
            run = str(uuid.uuid4())
            with lock:
                early = runs.pop(key, None)
                if found is not None:
                    c.check_in(found[0], "start", {"run_id": run, "monitor": found[1]})
                if early is None:
                    runs[key] = (found[0], run, time.monotonic()) if found is not None else None
                elif found is not None:
                    finish(c, found[0], run, None, early)

    def finished(c: Client, event: Any) -> None:
        key = (event.job_id, event.scheduled_run_time)
        with lock:
            if key not in runs:
                runs[key] = event
                return
            started = runs.pop(key)
            if started is not None:
                target, run, since = started
                finish(c, target, run, since, event)

    def on_event(event: Any) -> None:
        try:
            from . import _ensure

            c = client or _ensure()
            if c._active:
                (submitted if event.code == EVENT_JOB_SUBMITTED else finished)(c, event)
        except Exception:
            pass

    # Not EVENT_JOB_MISSED: a missed run was never submitted, so it would wait in runs for a start that never comes.
    scheduler.add_listener(on_event, EVENT_JOB_SUBMITTED | EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)

    def reports(job: Any) -> bool:
        try:
            from . import _ensure

            return plan(client or _ensure(), job) is not None
        except Exception:
            return False

    def wrap(executor: Any) -> None:
        submit = executor.submit_job
        executor.submit_job = lambda job, run_times: submit(_in_unit(client, job, reports(job)), run_times)

    # APScheduler has no hook inside a run, so each executor is handed a copy of the job whose function starts the unit.
    with scheduler._executors_lock:
        for executor in scheduler._executors.values():
            wrap(executor)
    scheduler.add_listener(lambda event: wrap(scheduler._executors[event.alias]), EVENT_EXECUTOR_ADDED)


def _in_unit(client: Client | None, job: Any, reports: bool) -> Any:
    """A copy of job whose function runs as a unit of work of its own, in which the error of a job that checks in is
    captured; a process pool's copy runs the bare function."""
    from apscheduler.util import iscoroutinefunction_partial

    func = job.func

    def begin() -> Unit | None:
        try:
            from . import _ensure

            c = client or _ensure()
            return c._begin({}, job.name, INTERNAL) if c._active else None
        except Exception:
            return None

    def end(unit: Unit | None, error: BaseException | None) -> None:
        try:
            if unit is None:
                return
            try:
                if reports and isinstance(error, Exception):
                    setattr(error, EVENT, unit.client._capture(error, None, JOB))
            finally:
                unit.finish(error)
        except Exception:
            pass

    def run(*args: Any, **kwargs: Any) -> Any:
        unit = begin()
        try:
            result = func(*args, **kwargs)
        except BaseException as error:
            end(unit, error)
            raise
        end(unit, None)
        return result

    async def run_async(*args: Any, **kwargs: Any) -> Any:
        unit = begin()
        try:
            result = await func(*args, **kwargs)
        except BaseException as error:
            end(unit, error)
            raise
        end(unit, None)
        return result

    copy = object.__new__(type(job))
    for slot in type(job).__slots__:
        if slot != "__weakref__" and hasattr(job, slot):
            setattr(copy, slot, getattr(job, slot))
    copy.func = run_async if iscoroutinefunction_partial(func) else run
    return copy


def _monitor(trigger: Any) -> tuple[dict[str, Any] | None, bool]:
    """A trigger as a monitor config, None when a heartbeat cannot follow it, and whether it fires more often than once a minute."""
    from apscheduler.triggers.cron import CronTrigger
    from apscheduler.triggers.interval import IntervalTrigger

    if isinstance(trigger, IntervalTrigger):
        seconds = int(trigger.interval.total_seconds())
        return (None, True) if seconds < MINUTE else ({"interval_seconds": seconds}, False)
    if not isinstance(trigger, CronTrigger):
        return None, False
    fields = {field.name: field for field in trigger.fields}
    within = _values(fields["second"])
    if within is None or len(within) > 1:
        return None, within is not None
    values = [_values(fields[name]) for name in CRON_FIELDS]
    if not (fields["year"].is_default and fields["week"].is_default) or None in values:
        return None, False
    # APScheduler counts weekdays from Monday as 0, cron from Sunday.
    values[4] = {(day + 1) % 7 for day in values[4] or ()}
    return {"schedule": cron(*(v or () for v in values)), "timezone": str(trigger.timezone)}, False


def _values(field: Any) -> set[int] | None:
    """Every value a cron field allows, or None for an expression plain cron has no word for (the last day, the 2nd Friday)."""
    from apscheduler.triggers.cron.expressions import LastDayOfMonthExpression, WeekdayPositionExpression
    from apscheduler.triggers.cron.fields import MAX_VALUES, MIN_VALUES

    low, high = MIN_VALUES[field.name], MAX_VALUES[field.name]
    found: set[int] = set()
    for expression in field.expressions:
        if isinstance(expression, (LastDayOfMonthExpression, WeekdayPositionExpression)):
            return None
        first = getattr(expression, "first", low)
        last = getattr(expression, "last", high)
        found.update(range(first, (high if last is None else last) + 1, expression.step or 1))
    return found
