"""Generic WSGI middleware: app = TasalioMiddleware(app). Bottle, Falcon, Pyramid and any other WSGI app."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from typing import Any

from ._client import Client, Unit


class TasalioMiddleware:
    def __init__(self, app: Callable[..., Any], client: Client | None = None) -> None:
        self.app = app
        self._client = client

    def __call__(self, environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        unit = begin(self._client, environ)
        if unit is None:
            return self.app(environ, start_response)  # type: ignore[no-any-return]

        def start(status: str, headers: list[tuple[str, str]], *args: Any) -> Any:
            try:
                unit.status = int(status.split(" ", 1)[0])
            except Exception:
                pass
            return start_response(status, headers, *args)

        try:
            result = self.app(environ, start)
        except BaseException as error:
            end(unit, error)
            raise
        wrapper = environ.get("wsgi.file_wrapper")
        if isinstance(wrapper, type) and isinstance(result, wrapper):
            # Handed back as is, so the server can still send the file itself (sendfile, uWSGI offload).
            end(unit, None)
            return result  # type: ignore[return-value]
        return _Body(result, unit)


def begin(client: Client | None, environ: dict[str, Any]) -> Unit | None:
    try:
        from . import _ensure

        client = client or _ensure()
        # A request already inside the middleware keeps its one unit, however many times the app was wrapped.
        if not client._active or "tasalio.unit" in environ:
            return None
        headers = {k.removeprefix("HTTP_").replace("_", "-").lower(): v for k, v in environ.items()
                   if (k.startswith("HTTP_") or k in ("CONTENT_TYPE", "CONTENT_LENGTH")) and isinstance(v, str) and v}
        method = str(environ.get("REQUEST_METHOD", "GET"))
        path = str(environ.get("SCRIPT_NAME", "")) + str(environ.get("PATH_INFO", ""))
        host = headers.get("host") or str(environ.get("SERVER_NAME", ""))
        unit = client._begin_request(headers, method, str(environ.get("wsgi.url_scheme", "http")), host, path)
        environ["tasalio.unit"] = unit
        return unit
    except Exception:
        return None


def end(unit: Unit, error: BaseException | None) -> None:
    if getattr(unit, "_ended", False):
        return
    unit._ended = True  # type: ignore[attr-defined]
    try:
        if isinstance(error, Exception):
            unit.status = unit.status if unit.status and unit.status >= 500 else 500
            unit.client._capture(error, None, {"mechanism": "framework", "handled": False})
        unit.finish(error)
    except Exception:
        pass


class _Body:
    def __init__(self, result: Iterable[bytes], unit: Unit) -> None:
        self.result = result
        self.unit = unit

    def __iter__(self) -> Iterator[bytes]:
        try:
            yield from self.result
        except BaseException as error:
            end(self.unit, error)
            raise
        end(self.unit, None)

    def close(self) -> None:
        try:
            close = getattr(self.result, "close", None)
            if close is not None:
                close()
        finally:
            end(self.unit, None)
