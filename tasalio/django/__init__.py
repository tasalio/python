"""Django: add "tasalio.django" to INSTALLED_APPS. Options come from settings.TASALIO and TASALIO_* env vars.

The app inserts TasalioMiddleware first in MIDDLEWARE, captures what Django reports through
got_request_exception, puts request.user on errors once something has loaded it, links a login to the visitor's device,
traces ORM queries, and filters the names sensitive_post_parameters gave a view from whatever is recorded during its request.
"""
from __future__ import annotations

import re
import sys
from collections.abc import Collection
from typing import Any

from .._client import Client, Unit
from .._scope import CLIENT

__all__ = ["TasalioMiddleware"]

MIDDLEWARE = "tasalio.django.TasalioMiddleware"


class TasalioMiddleware:
    sync_capable = True
    async_capable = True

    def __init__(self, get_response: Any) -> None:
        from asgiref.sync import iscoroutinefunction, markcoroutinefunction

        self.get_response = get_response
        self.is_async = iscoroutinefunction(get_response)
        if self.is_async:
            markcoroutinefunction(self)

    def __call__(self, request: Any) -> Any:
        if self.is_async:
            return self._async_call(request)
        unit = _begin(request)
        if unit is None:
            return self.get_response(request)
        try:
            response = self.get_response(request)
        except BaseException as error:
            _end(unit, request, None, error)
            raise
        return _respond(unit, request, response)

    async def _async_call(self, request: Any) -> Any:
        unit = _begin(request)
        if unit is None:
            return await self.get_response(request)
        try:
            response = await self.get_response(request)
        except BaseException as error:
            _end(unit, request, None, error)
            raise
        return _respond(unit, request, response)


def _client() -> Client:
    from .. import _ensure

    return _ensure()


def _begin(request: Any) -> Unit | None:
    try:
        client = _client()
        if not client._active:
            return None
        headers = {k.lower(): v for k, v in request.headers.items()}
        unit = client._begin_request(headers, request.method or "GET", request.scheme, headers.get("host", ""), request.path)
        unit.scope.user_resolver = lambda: _user_id(request)
        unit.scope.route_resolver = lambda: _route(request)
        unit.scope.key_resolver = lambda: _sensitive(request)
        return unit
    except Exception:
        return None


def _user_id(request: Any) -> object:
    """The user only when something already loaded it: forcing request.user costs a session and a user query,
    and in an async view raises SynchronousOnlyOperation."""
    from django.utils.functional import LazyObject

    found = vars(request)
    user = found.get("user")
    if user is None or isinstance(user, LazyObject):
        user = found.get("_cached_user") or found.get("_acached_user")
    return user.pk if getattr(user, "is_authenticated", False) else None


def _sensitive(request: Any) -> Collection[str]:
    """The POST parameter names sensitive_post_parameters gave the view that is running, as exact names the way Django
    reads them. "__ALL__" is every parameter of a form already parsed: the SDK never reads a body to learn its names."""
    found = vars(request)
    names: Collection[str] = found.get("sensitive_post_parameters") or ()
    if names == "__ALL__":
        return found.get("_post") or ()
    return names


def _route(request: Any) -> str | None:
    match = getattr(request, "resolver_match", None)
    return "/" + str(match.route).lstrip("^/") if match is not None and match.route else None


def _respond(unit: Unit, request: Any, response: Any) -> Any:
    if getattr(response, "streaming", False) and hasattr(response, "_resource_closers"):
        response._resource_closers.append(lambda: _end(unit, request, response, None))
    else:
        _end(unit, request, response, None)
    return response


def _end(unit: Unit, request: Any, response: Any, error: BaseException | None) -> None:
    try:
        unit.set_route(_route(request))
        unit.status = getattr(response, "status_code", None) or (500 if error is not None else None)
        if isinstance(error, Exception):
            unit.client._capture(error, None, {"mechanism": "framework", "handled": False})
        unit.finish(error)
    except Exception:
        pass


def _got_request_exception(sender: Any, request: Any = None, **extra: Any) -> None:
    try:
        error = sys.exc_info()[1]
        if error is not None:
            _client()._capture(error, None, {"mechanism": "framework", "handled": False})
    except Exception:
        pass


def _logged_in(sender: Any, request: Any = None, user: Any = None, **extra: Any) -> None:
    try:
        if user is not None and user.pk is not None:
            _client().identify(user.pk)
    except Exception:
        pass


def _logged_out(sender: Any, request: Any = None, user: Any = None, **extra: Any) -> None:
    try:
        _client().set_user(None)
    except Exception:
        pass


MAX_SQL_BYTES = 16384
# Every literal a statement can carry: quoted strings with either escape, dollar-quoted bodies, hex and numbers.
# A string the cut left open is masked to the end.
_LITERALS = re.compile(r"'(?:''|\\.|[^'\\])*(?:'|$)|\$(\w*)\$.*?(?:\$\1\$|$)|\b0[xX][0-9a-fA-F]+\b|\b\d+(?:\.\d+)?(?:[eE][+-]?\d+)?\b", re.S)


def _query(execute: Any, sql: Any, params: Any, many: bool, context: dict[str, Any]) -> Any:
    from .. import get_client

    client = get_client()
    parent = client._span_var.get() if client is not None and client._active else None
    if client is None or parent is None or not parent.recording:
        return execute(sql, params, many, context)
    text = (sql if isinstance(sql, str) else str(sql))[:MAX_SQL_BYTES]
    operation = text.split(None, 1)[0].upper() if text.strip() else "QUERY"
    span = client._new_span(operation, CLIENT, client._scope(), parent, {
        "db.system.name": getattr(context.get("connection"), "vendor", "other_sql"),
        "db.query.text": _LITERALS.sub("?", text), "db.operation.name": operation,
    })
    try:
        return execute(sql, params, many, context)
    except Exception as error:
        span.set_error(error)
        raise
    finally:
        span.end()


def _connected(sender: Any, connection: Any, **extra: Any) -> None:
    if _query not in connection.execute_wrappers:
        connection.execute_wrappers.append(_query)


def setup() -> None:
    import os

    from django.conf import settings
    from django.contrib.auth.signals import user_logged_in, user_logged_out
    from django.core.signals import got_request_exception
    from django.db.backends.signals import connection_created

    from .. import init

    options = dict(getattr(settings, "TASALIO", None) or {})
    if "service" not in options and not os.environ.get("TASALIO_SERVICE"):
        module = os.environ.get("DJANGO_SETTINGS_MODULE", "")
        if module:
            options["service"] = module.split(".")[0]
    init(options)
    middleware = list(settings.MIDDLEWARE)
    if MIDDLEWARE not in middleware:
        settings.MIDDLEWARE = [MIDDLEWARE, *middleware]
    got_request_exception.connect(_got_request_exception, weak=False, dispatch_uid="tasalio")
    user_logged_in.connect(_logged_in, weak=False, dispatch_uid="tasalio")
    user_logged_out.connect(_logged_out, weak=False, dispatch_uid="tasalio")
    connection_created.connect(_connected, weak=False, dispatch_uid="tasalio")
