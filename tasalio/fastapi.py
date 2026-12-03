"""FastAPI and Starlette: app.add_middleware(TasalioMiddleware)."""
from __future__ import annotations

from typing import Any

from .asgi import Scope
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
