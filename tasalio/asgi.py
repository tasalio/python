"""Generic ASGI middleware: app = TasalioMiddleware(app). Starlette, FastAPI, Litestar, Quart and any other ASGI app."""
from __future__ import annotations

from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any

from ._client import Client, Unit
from ._scope import SERVER

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]


class TasalioMiddleware:
    def __init__(self, app: Callable[[Scope, Receive, Send], Awaitable[None]], client: Client | None = None) -> None:
        self.app = app
        self._client = client

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        unit = self._begin(scope) if scope.get("type") == "http" else None
        if unit is None:
            try:
                return await self.app(scope, receive, send)
            except Exception as error:
                if scope.get("type") in ("websocket", "lifespan"):
                    _report(self._client, error)
                raise

        async def send_wrapper(message: Message) -> None:
            if message.get("type") == "http.response.start":
                try:
                    unit.status = int(message.get("status", 0))
                except Exception:
                    pass
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        except BaseException as error:
            self._end(unit, scope, error)
            raise
        self._end(unit, scope, None)

    def _begin(self, scope: Scope) -> Unit | None:
        try:
            from . import _ensure

            client = self._client or _ensure()
            if not client._active:
                return None
            headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers") or ()}
            method = str(scope.get("method", "GET"))
            path = str(scope.get("root_path", "")) + str(scope.get("path", ""))
            server = scope.get("server") or ("", None)
            host = headers.get("host") or str(server[0])
            url = f"{scope.get('scheme', 'http')}://{host}{path}"
            attributes = {"http.request.method": method, "url.path": path, "server.address": host.split(":")[0]}
            unit = client._begin(headers, method, SERVER, attributes, client._request_info(method, url, headers), method)
            unit.scope.route_resolver = lambda: self.route(scope)
            return unit
        except Exception:
            return None

    def route(self, scope: Scope) -> str | None:
        route = scope.get("route")
        path = route if isinstance(route, str) else getattr(route, "path", None)
        return path if isinstance(path, str) else None

    def _end(self, unit: Unit, scope: Scope, error: BaseException | None) -> None:
        try:
            unit.set_route(self.route(scope))
            if isinstance(error, Exception):
                unit.status = unit.status if unit.status and unit.status >= 500 else 500
                unit.client._capture(error, None, {"mechanism": "framework", "handled": False})
            unit.finish(error)
        except Exception:
            pass


def _report(client: Client | None, error: BaseException) -> None:
    try:
        from . import _ensure

        (client or _ensure())._capture(error, None, {"mechanism": "framework", "handled": False})
    except Exception:
        pass
