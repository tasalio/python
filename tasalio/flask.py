"""Flask: Tasalio(app), or Tasalio().init_app(app) with an app factory."""
from __future__ import annotations

import sys
from typing import Any

from ._client import Client
from .wsgi import TasalioMiddleware

__all__ = ["Tasalio"]


class Tasalio:
    def __init__(self, app: Any = None, client: Client | None = None) -> None:
        self._client = client
        if app is not None:
            self.init_app(app)

    def init_app(self, app: Any) -> None:
        from flask import got_request_exception, request

        if "tasalio" in app.extensions:
            return
        app.extensions["tasalio"] = self
        app.wsgi_app = TasalioMiddleware(app.wsgi_app, self._client)

        def route() -> None:
            try:
                unit = request.environ.get("tasalio.unit")
                if unit is not None and request.url_rule is not None:
                    unit.set_route(request.url_rule.rule)
            except Exception:
                pass

        app.before_request(route)

        def failed(sender: Any, exception: BaseException | None = None, **extra: Any) -> None:
            try:
                unit = request.environ.get("tasalio.unit")
                error = exception or sys.exc_info()[1]
                if unit is not None and error is not None:
                    unit.client._capture(error, None, {"mechanism": "framework", "handled": False})
            except Exception:
                pass

        got_request_exception.connect(failed, app, weak=False)
