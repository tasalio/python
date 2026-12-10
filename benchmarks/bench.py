"""Overhead of the SDK against the budgets of spec section 27.

    python benchmarks/bench.py                   the table for the README's Overhead section; fails when a counter is over its budget
    python benchmarks/bench.py --json out.json   the numbers, for a later run to compare with
    python benchmarks/bench.py --base out.json   also fails when a counter is 10% over the base, or a timing twice the base
    python benchmarks/bench.py --soak 1800       requests against an ingest that hangs every other sixth of the run
"""
from __future__ import annotations

import argparse
import asyncio
import gc
import http.server
import itertools
import json
import os
import statistics
import sys
import threading
import time
import tracemalloc
from typing import Any

import tasalio
from tasalio.asgi import TasalioMiddleware as Asgi
from tasalio.wsgi import TasalioMiddleware as Wsgi

# Measure: (label, unit, the spec's budget, whether it is a counter). A counter is the same on every run, a timing is not.
MEASURES: dict[str, tuple[str, str, float | None, bool]] = {
    "track": ("`track` in the calling thread", "µs", 10, False),
    "track_bytes": ("Allocated by one `track`", "B", 4096, True),
    "track_hang": ("`track` while ingest hangs", "µs", None, False),
    "log": ("`logger.info` in the calling thread", "µs", None, False),
    "capture_first": ("`capture_exception`, the first of its kind", "µs", 100, False),
    "capture_dedup": ("`capture_exception`, deduplicated", "µs", 5, False),
    "wsgi_p50": ("Added to a WSGI request, p50", "µs", 20, False),
    "wsgi_p99": ("Added to a WSGI request, p99", "µs", 100, False),
    "wsgi_bytes": ("Allocated per WSGI request", "B", 8192, True),
    "asgi_p50": ("Added to an ASGI request, p50", "µs", 20, False),
    "asgi_p99": ("Added to an ASGI request, p99", "µs", 100, False),
    "asgi_bytes": ("Allocated per ASGI request", "B", 8192, True),
    "send_cpu": ("CPU per record on the send path (JSON and gzip)", "µs", 5, False),
    "queue_kib": ("Memory of a queue of 1,000 records of 1 KiB", "KiB", 2048, True),
    "requests": ("Requests to send 1,000 events", "", None, True),
    "connections": ("Connections opened over 5 flushes", "", None, True),
}


def accept(*args: Any) -> tuple[int, dict[str, str], bytes]:
    return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'


def client(**options: Any) -> tasalio.Client:
    return tasalio.Client(**{"key": "tsl_sk_bench", "host": "http://bench", "transport": accept, "default_integrations": False,
                             "flush_interval_ms": 3_600_000, "flush_at": 1_000_000, "max_logs_per_second": 0, **options})


class Ingest(http.server.ThreadingHTTPServer):
    """Accepts everything, counts connections, and answers nothing while `healthy` is clear."""

    daemon_threads = True

    def __init__(self) -> None:
        self.connections = 0
        self.healthy = threading.Event()
        self.healthy.set()
        super().__init__(("127.0.0.1", 0), Answer)
        threading.Thread(target=self.serve_forever, name="ingest", daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server_address[1]}"

    def process_request(self, request: Any, client_address: Any) -> None:
        self.connections += 1
        super().process_request(request, client_address)

    def handle_error(self, request: Any, client_address: Any) -> None:
        """The client gave up on a request this held: expected, and not worth a traceback."""


class Answer(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: Ingest

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.server.healthy.wait()
        body = accept()[2]
        self.send_response(202)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        self.do_POST()

    def log_message(self, *args: Any) -> None:
        pass


def per_call(fn: Any, n: int) -> float:
    started = time.perf_counter()
    for _ in range(n):
        fn()
    return (time.perf_counter() - started) / n * 1e6


def allocated(fn: Any, n: int = 256) -> float:
    """The most one call holds at once, averaged: what it allocates and has not yet freed when it peaks."""
    fn()
    tracemalloc.start()
    total = 0
    for _ in range(n):
        before = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        fn()
        total += tracemalloc.get_traced_memory()[1] - before
    tracemalloc.stop()
    return total / n


def spread(samples: list[int], bare: float) -> tuple[float, float]:
    samples.sort()
    return samples[len(samples) // 2] / 1000 - bare, samples[len(samples) * 99 // 100] / 1000 - bare


def thrown() -> BaseException:
    try:
        raise ValueError("bench")
    except ValueError as error:
        return error


def first(c: tasalio.Client, failure: BaseException) -> None:
    failure.__tasalio_seen__ = False  # type: ignore[attr-defined]
    c._recent.clear()
    c._shapes.clear()
    c.capture_exception(failure)


def wsgi_app(environ: Any, start: Any) -> list[bytes]:
    start("200 OK", [])
    return [b"ok"]


async def asgi_app(scope: Any, receive: Any, send: Any) -> None:
    await send({"type": "http.response.start", "status": 200})


async def noop(message: Any = None) -> None:
    pass


def started(*args: Any) -> None:
    pass


ENVIRON = {"REQUEST_METHOD": "GET", "PATH_INFO": "/users/7", "HTTP_HOST": "app", "wsgi.url_scheme": "http"}
SCOPE = {"type": "http", "method": "GET", "path": "/users/7", "headers": [(b"host", b"app")]}


def measure() -> dict[str, float]:
    n = 20_000
    out: dict[str, float] = {}
    c = client(max_queue_size=n * 4, max_queue_bytes=1 << 30)
    track = lambda: c.track("signed_up", {"plan": "pro", "seats": 3})
    out["track"] = per_call(track, n)
    out["log"] = per_call(lambda: c.logger.info("paid", {"order": 7}), n)
    failure = thrown()
    out["capture_first"] = per_call(lambda: first(c, failure), 2000)
    same = iter([thrown() for _ in range(2001)])
    c.capture_exception(next(same))
    out["capture_dedup"] = per_call(lambda: c.capture_exception(next(same)), 2000)
    queued = c._dispatcher.pending()
    cpu = time.process_time()
    c.flush(60_000)
    out["send_cpu"] = (time.process_time() - cpu) / queued * 1e6
    out["track_bytes"] = allocated(track)

    sent: list[str] = []
    counting = client(transport=lambda method, url, *rest: (sent.append(url), accept())[1])
    for i in range(1000):
        counting.track("signed_up", {"seats": i})
    counting.flush(60_000)
    out["requests"] = len(sent)

    tracemalloc.start()
    full = client()
    before = tracemalloc.get_traced_memory()[0]
    for i in range(1000):
        full.track("signed_up", {"seats": i, **{key: key * 215 for key in "abcd"}})
    out["queue_kib"] = (tracemalloc.get_traced_memory()[0] - before) / 1024
    if not 1000 <= full._dispatcher.bytes / 1000 <= 1100:
        raise SystemExit(f"the queue's records are {full._dispatcher.bytes / 1000:.0f} bytes each, not 1 KiB")
    tracemalloc.stop()

    wrapped = Wsgi(wsgi_app, client())
    bare = per_call(lambda: list(wsgi_app(dict(ENVIRON), started)), n)
    samples = []
    for _ in range(n):
        started_ns = time.perf_counter_ns()
        list(wrapped(dict(ENVIRON), started))
        samples.append(time.perf_counter_ns() - started_ns)
    out["wsgi_p50"], out["wsgi_p99"] = spread(samples, bare)
    out["wsgi_bytes"] = allocated(lambda: list(wrapped(dict(ENVIRON), started)))

    asgi = Asgi(asgi_app, client())

    async def run(target: Any) -> list[int]:
        taken = []
        for _ in range(n):
            started_ns = time.perf_counter_ns()
            await target(dict(SCOPE), noop, noop)
            taken.append(time.perf_counter_ns() - started_ns)
        return taken

    bare = statistics.median(asyncio.run(run(asgi_app))) / 1000
    out["asgi_p50"], out["asgi_p99"] = spread(asyncio.run(run(asgi)), bare)
    loop = asyncio.new_event_loop()
    out["asgi_bytes"] = allocated(lambda: loop.run_until_complete(asgi(dict(SCOPE), noop, noop))) - allocated(
        lambda: loop.run_until_complete(asgi_app(dict(SCOPE), noop, noop)))
    loop.close()

    ingest = Ingest()
    real = tasalio.Client(key="tsl_sk_bench", host=ingest.url, default_integrations=False, flush_interval_ms=3_600_000)
    for _ in range(5):
        real.track("signed_up")
        real._config_loaded.wait(5)
        real.flush(5000)
    out["connections"] = ingest.connections
    ingest.healthy.clear()
    out["track_hang"] = per_call(lambda: real.track("signed_up", {"plan": "pro", "seats": 3}), n)
    closing = time.monotonic()
    real.close(200)
    if time.monotonic() - closing > 0.3:
        raise SystemExit("close() outlasted its timeout by more than 100 ms while ingest hung")
    ingest.healthy.set()
    return out


def compare(head: dict[str, float], base: dict[str, float]) -> list[str]:
    failed = []
    for key, (label, unit, budget, counter) in MEASURES.items():
        value, was = head[key], base.get(key)
        if counter and budget is not None and value > budget:
            failed.append(f"{label}: {value:.0f} {unit} is over the budget of {budget:.0f} {unit}")
        if was is not None and value > was * (1.1 if counter else 2):
            failed.append(f"{label}: {value:.1f} {unit} against {was:.1f} {unit} on the base")
    return failed


def soak(seconds: float) -> list[str]:
    """200 requests a second while ingest hangs every other sixth of the run. The heap and the threads are read at the end of each healthy sixth."""
    ingest = Ingest()
    c = tasalio.Client(key="tsl_sk_bench", host=ingest.url, default_integrations=False, request_timeout_ms=2000)

    def app(environ: Any, start: Any) -> list[bytes]:
        c.track("signed_up", {"plan": "pro"})
        c.logger.info("paid", {"order": 7})
        return wsgi_app(environ, start)

    wrapped = Wsgi(app, c)
    tracemalloc.start()
    readings: list[tuple[int, int]] = []
    began = time.monotonic()
    for sixth in range(6):
        ingest.healthy.set() if sixth % 2 == 0 else ingest.healthy.clear()
        until = began + (sixth + 1) * seconds / 6
        while (now := time.monotonic()) < until:
            list(wrapped(dict(ENVIRON), started))
            time.sleep(max(0.0, 0.005 - (time.monotonic() - now)))
        if sixth % 2 == 0:
            c.flush(10_000)
            gc.collect()
            readings.append((tracemalloc.get_traced_memory()[0], sum(t.name.startswith("tasalio") for t in threading.enumerate())))
    ingest.healthy.set()
    c.close()
    failed = []
    for (heap, threads), (later, after) in itertools.pairwise(readings):
        if later - heap > 1024 * 1024 * max(1.0, seconds / 3 / 600):
            failed.append(f"the heap grew {(later - heap) / 1024:.0f} KiB in {seconds / 3:.0f} s")
        if after != threads:
            failed.append(f"{threads} threads became {after}")
    print(f"heap {[h // 1024 for h, _ in readings]} KiB, threads {[t for _, t in readings]}")
    return failed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--json")
    parser.add_argument("--base")
    parser.add_argument("--soak", type=float)
    args = parser.parse_args()
    if args.soak:
        failed = soak(args.soak)
    else:
        head = measure()
        print("| | | Budget |\n|---|---|---|")
        for key, (label, unit, budget, counter) in MEASURES.items():
            print(f"| {label} | {head[key]:.{0 if counter else 1}f} {unit} | {'' if budget is None else f'{budget:g} {unit}'} |")
        if args.json:
            with open(args.json, "w") as file:
                json.dump(head, file, indent=2)
        base: dict[str, float] = {}
        if args.base and os.path.exists(args.base):
            with open(args.base) as file:
                base = json.load(file)
        elif args.base:
            print("no numbers from the base to compare with", file=sys.stderr)
        failed = compare(head, base)
    for line in failed:
        print(f"FAIL {line}", file=sys.stderr)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
