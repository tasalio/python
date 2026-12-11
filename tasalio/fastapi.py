"""FastAPI and Starlette: app.add_middleware(TasalioMiddleware).

An exception an exception handler turns into a 5xx answer, HTTPException(500) included, is reported too.
"""
from __future__ import annotations

import functools
import inspect
from typing import Any

from .asgi import Scope, _report
from .asgi import TasalioMiddleware as _AsgiMiddleware

__all__ = ["TasalioMiddleware"]


class TasalioMiddleware(_AsgiMiddleware):
    def route(self, scope: Scope) -> str | None:
        found = super().route(scope)
        if found:
            return found
        try:
            from starlette.routing import Match

            app: Any = scope.get("app")
            for route in getattr(app, "routes", None) or ():
                match, _ = route.matches(scope)
                if match == Match.FULL:
                    path = getattr(route, "path", None)
                    return path if isinstance(path, str) else None
        except Exception:
            pass
        return None


def _watch(handler: Any) -> Any:
    def check(response: Any, error: Exception) -> Any:
        if getattr(response, "status_code", 0) >= 500:
            _report(None, error)
        return response

    if _is_async(handler):
        async def watched(request: Any, error: Exception) -> Any:
            return check(await handler(request, error), error)

        return watched

    # Starlette runs a plain function in its thread pool; the wrapper must stay one so it does.
    def watched_sync(request: Any, error: Exception) -> Any:
        return check(handler(request, error), error)

    return watched_sync


def _is_async(fn: Any) -> bool:
    while isinstance(fn, functools.partial):
        fn = fn.func
    return inspect.iscoroutinefunction(fn) or (callable(fn) and inspect.iscoroutinefunction(fn.__call__))


def _patch() -> None:
    # Before any app is built: Starlette makes its ExceptionMiddleware ahead of user middleware.
    try:
        from starlette.middleware.exceptions import ExceptionMiddleware

        init = ExceptionMiddleware.__init__

        def patched(self: Any, *args: Any, **kwargs: Any) -> None:
            init(self, *args, **kwargs)
            try:
                for kind, handler in list(self._exception_handlers.items()):
                    self._exception_handlers[kind] = _watch(handler)
            except Exception:
                pass

        ExceptionMiddleware.__init__ = patched  # type: ignore[method-assign]
    except Exception:
        pass


_patch()
