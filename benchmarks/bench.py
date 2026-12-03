"""Overhead of the SDK: python benchmarks/bench.py. Numbers go in the README's Overhead section."""
from __future__ import annotations

import asyncio
import time
import tracemalloc
from typing import Any

import tasalio
from tasalio.asgi import TasalioMiddleware as Asgi
from tasalio.wsgi import TasalioMiddleware as Wsgi


def accept(*args: Any) -> tuple[int, dict[str, str], bytes]:
    return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'


def client(**options: Any) -> tasalio.Client:
    return tasalio.Client(key="tsl_sk_bench", host="http://bench", transport=accept, default_integrations=False,
                          flush_interval_ms=3_600_000, flush_at=1_000_000, **options)


def per_call(fn: Any, n: int) -> float:
    started = time.perf_counter()
    for _ in range(n):
        fn()
    return (time.perf_counter() - started) / n * 1e6


def capture(c: tasalio.Client, failure: BaseException) -> None:
    failure.__tasalio_seen__ = False  # type: ignore[attr-defined]
    c._recent.clear()
    c.capture_exception(failure)


def main() -> None:
    n = 20_000
    c = client(max_queue_size=n * 4)
    try:
        raise ValueError("bench")
    except ValueError as error:
        failure = error
    rows = [
        ("track (caller)", per_call(lambda: c.track("signed_up", {"plan": "pro", "seats": 3}), n), "µs"),
        ("logger.info (caller)", per_call(lambda: c.logger.info("paid", {"order": 7}), n), "µs"),
        ("capture_exception (caller)", per_call(lambda: capture(c, failure), 2000), "µs"),
    ]
    queued = c._dispatcher.pending()
    started = time.process_time()
    c.flush(60_000)
    rows.append(("send path, CPU per record", (time.process_time() - started) / queued * 1e6, "µs"))

    tracemalloc.start()
    full = client(max_queue_size=1000)
    before = tracemalloc.get_traced_memory()[0]
    for i in range(1000):
        full.track("signed_up", {"plan": "pro", "seats": i, "source": "x" * 100})
    rows.append(("queue at its cap (1000 events)", (tracemalloc.get_traced_memory()[0] - before) / 1024, "KiB"))
    tracemalloc.stop()

    environ = {"REQUEST_METHOD": "GET", "PATH_INFO": "/users/7", "HTTP_HOST": "app", "wsgi.url_scheme": "http"}

    def app(environ: Any, start: Any) -> list[bytes]:
        start("200 OK", [])
        return [b"ok"]

    wrapped = Wsgi(app, client())
    bare = per_call(lambda: list(app(environ, lambda *a: None)), n)
    rows.append(("WSGI request, added latency", per_call(lambda: list(wrapped(environ, lambda *a: None)), n) - bare, "µs"))

    async def asgi_app(scope: Any, receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200})

    async def noop(message: Any) -> None:
        pass

    scope = {"type": "http", "method": "GET", "path": "/users/7", "headers": [(b"host", b"app")]}
    asgi = Asgi(asgi_app, client())

    async def run(target: Any) -> float:
        started = time.perf_counter()
        for _ in range(n):
            await target(dict(scope), noop, noop)
        return (time.perf_counter() - started) / n * 1e6

    rows.append(("ASGI request, added latency", asyncio.run(run(asgi)) - asyncio.run(run(asgi_app)), "µs"))
    for name, value, unit in rows:
        print(f"| {name} | {value:.1f} {unit} |")


if __name__ == "__main__":
    main()
