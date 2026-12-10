"""RQ: call tasalio.rq.setup() where the app that enqueues starts and where the worker does.

Each job runs in its own scope, continuing the trace and identity of whatever enqueued it, which travel in job.meta, with
a CONSUMER span. A failed job is captured with mechanism "job". A worker sends what is queued after each job: the work
horse that ran it ends with os._exit, which runs no exit hook.
"""
from __future__ import annotations

import functools
from collections.abc import Callable
from typing import Any

from ._client import Client, Unit
from ._errors import describe

__all__ = ["setup"]

_units: dict[str, Unit] = {}
_client: Client | None = None
_patched = False


def setup(client: Client | None = None) -> None:
    from rq import Queue, Worker

    global _client, _patched
    _client = client
    if _patched:
        return
    _patched = True
    for owner, name, around in ((Queue, "create_job", _create), (Worker, "perform_job", _perform), (Worker, "handle_exception", _failed)):
        try:
            _wrap(owner, name, around)
        except Exception as error:
            _get()._say("warn", f"rq:{name}", f"rq's {name} could not be patched and is left as it was: {error!r}")


def _get() -> Client:
    from . import _ensure

    return _client or _ensure()


def _wrap(owner: Any, name: str, around: Callable[..., Any]) -> None:
    # On the class that defines it: every worker class shares perform_job through a base that has moved between releases.
    owner = next(kind for kind in owner.__mro__ if name in vars(kind))
    original = vars(owner)[name]

    @functools.wraps(original)
    def patched(*args: Any, **kwargs: Any) -> Any:
        return around(original, *args, **kwargs)

    setattr(owner, name, patched)


def _create(original: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    job = original(*args, **kwargs)
    try:
        job.meta.update(_get()._carried())
    except Exception:
        pass
    return job


def _perform(original: Callable[..., Any], worker: Any, job: Any, *args: Any, **kwargs: Any) -> Any:
    unit = _begin(job)
    try:
        return original(worker, job, *args, **kwargs)
    finally:
        if unit is not None:
            _end(job, unit)


def _begin(job: Any) -> Unit | None:
    try:
        client = _get()
        if not client._active:
            return None
        unit = client._begin_job(job.meta, job.func_name, "rq", job.origin)
        unit.scope.context["rq"] = {"job": job.func_name, "id": job.id}
        _units[job.id] = unit
        return unit
    except Exception:
        return None


def _end(job: Any, unit: Unit) -> None:
    try:
        _units.pop(job.id, None)
        unit.finish()
        unit.client._flush_job()
    except Exception:
        pass


def _failed(original: Callable[..., Any], worker: Any, job: Any, *exc_info: Any) -> Any:
    try:
        unit = _units.get(job.id)
        error = exc_info[1] if len(exc_info) > 1 else None
        if unit is not None and isinstance(error, Exception):
            unit.span.set_error(describe(error))
            unit.client._capture(error, None, {"mechanism": "job", "handled": False})
    except Exception:
        pass
    return original(worker, job, *exc_info)
