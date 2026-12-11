from __future__ import annotations

import asyncio
import decimal
import gzip
import http.client
import http.server
import json
import logging
import logging.config
import os
import socket
import struct
import sys
import threading
import time
import types
from collections import deque
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from helpers import Recorder, attrs, client, use
from spec_runner import load
from test_core import run_python

import tasalio
from tasalio import _errors
from tasalio._transport import HttpTransport, _proxy, decide

needs_fork = pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork on this platform")


class Ingest:
    """A local stub ingest whose answer is switched by `mode`: ok, 500, 429, 413, slow, drip, reset, garbage."""

    def __init__(self) -> None:
        self.mode = "ok"
        self.items: list[Any] = []
        self.paths: list[str] = []
        self.check_ins: list[str] = []
        self.stopped = threading.Event()
        ingest = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def do_POST(self) -> None:
                ingest.paths.append(self.path.split("?")[0])
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if self.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                body = json.loads(raw) if raw else {}
                if "status" in body:
                    ingest.check_ins.append(body["status"])
                mode = ingest.mode
                if mode == "reset":
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("HH" if os.name == "nt" else "ii", 1, 0))
                    self.close_connection = True
                    return
                if mode == "garbage":
                    self.wfile.write(b"\x00\xffnot http at all\r\n\r\n")
                    self.close_connection = True
                    return
                if mode == "slow" and ingest.stopped.wait(10):
                    return
                if mode == "stall":
                    self.wfile.write(b"HTTP/1.1 202 Accepted\r\nContent-Length: 100\r\n\r\n{")
                    ingest.stopped.wait(10)
                    return
                if mode == "close-idle":
                    self.close_connection = True
                if mode == "drip":
                    for byte in b"HTTP/1.1 202 Accepted\r\nContent-Length: 2\r\n\r\n{}":
                        if ingest.stopped.wait(0.05):
                            return
                        self.wfile.write(bytes([byte]))
                    return
                items = body.get("batch") or body.get("errors") or []
                status = {"500": 500, "429": 429}.get(mode, 413 if mode == "413" and len(items) > 10 else 202)
                if status == 202:
                    ingest.items += items
                answer = json.dumps({"error": "rate_limited"} if status == 429 else {}).encode()
                self.send_response(status)
                if status == 429:
                    self.send_header("Retry-After", "60")
                self.send_header("Content-Length", str(len(answer)))
                self.end_headers()
                self.wfile.write(answer)

            do_GET = do_POST  # noqa: N815

            def log_message(self, *args: Any) -> None:
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def ingest() -> Iterator[Ingest]:
    stub = Ingest()
    yield stub
    stub.stopped.set()
    stub.server.shutdown()


def closed_port() -> str:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{s.getsockname()[1]}"


@pytest.mark.parametrize("mode", ["down", "500", "429", "413", "slow", "reset", "garbage"])
def test_a_failing_ingest_never_slows_or_breaks_the_app(ingest: Ingest, mode: str) -> None:
    ingest.mode = mode
    c = tasalio.Client(key="tsl_sk_x", host=closed_port() if mode == "down" else ingest.url, default_integrations=False,
                       request_timeout_ms=500, flush_at=5)
    started = time.monotonic()
    for i in range(200):
        c.track("e", {"i": i})
        c.capture_message(f"m{i}")
        c.logger.info("l")
    assert time.monotonic() - started < 1.0
    started = time.monotonic()
    ok = c.flush(3000 if mode == "413" else 1000)
    assert time.monotonic() - started < 4
    assert c.close(500) is ok
    assert ok is (mode == "413")
    if mode == "413":
        assert len(ingest.items) == 400


@pytest.mark.parametrize("case", [pytest.param(c, id=c["name"]) for c in load("responses") if "fault" in c])
def test_a_fault_is_a_failure_within_the_one_deadline(ingest: Ingest, monkeypatch: Any, case: dict[str, Any]) -> None:
    fault = case["fault"]
    transport = HttpTransport(ingest.url, None, lambda *a: None)
    send = lambda timeout: transport("POST", ingest.url + "/v1/batch", b"{}", {}, timeout)
    if fault == "close-idle-sockets":
        ingest.mode = "close-idle"
        assert send(2)[0] == 202
        time.sleep(0.05)
        started = time.monotonic()
        assert send(2)[0] == 202, "the request was not sent again on a new connection"
        assert time.monotonic() - started < 0.5 and case["wait"] == 0
        return
    ingest.mode = {"hang": "slow", "headers-then-stall": "stall", "slow-accept": "ok"}.get(fault, fault)
    if fault == "slow-accept":
        connect = socket.create_connection
        monkeypatch.setattr(socket, "create_connection", lambda *a, **k: (ingest.stopped.wait(case["ms"] / 1000), connect(*a, **k))[1])
    started = time.monotonic()
    with pytest.raises((OSError, http.client.HTTPException)):
        send(0.3)
    assert time.monotonic() - started < 0.6
    decision = decide(0, None, {})
    assert (decision.action, decision.wait, decision.network) == (case["action"], 0, False)


class Dropped:
    """A kept-alive socket the far end has closed, as each OS reports it on the next send."""

    def __init__(self, error: type[OSError]) -> None:
        self.error = error

    def settimeout(self, timeout: float) -> None:
        pass

    def sendall(self, data: bytes) -> None:
        raise self.error()

    def close(self) -> None:
        pass


@pytest.mark.parametrize("error", [ConnectionResetError, ConnectionAbortedError, BrokenPipeError])
def test_a_kept_alive_connection_dropped_in_any_os_form_is_sent_again_once(ingest: Ingest, error: type[OSError]) -> None:
    transport = HttpTransport(ingest.url, None, lambda *a: None)
    assert transport("POST", ingest.url + "/v1/batch", b"{}", {}, 2)[0] == 202
    assert transport.conn is not None
    conn = transport.conn[1]
    assert conn.sock is not None
    conn.sock.close()
    conn.sock = Dropped(error)
    assert transport("POST", ingest.url + "/v1/batch", b"{}", {}, 2)[0] == 202
    assert ingest.paths == ["/v1/batch", "/v1/batch"]


def test_a_request_gives_up_at_its_deadline_however_late_its_thread_starts(ingest: Ingest, monkeypatch: Any) -> None:
    ingest.mode = "slow"

    class Late(threading.Thread):
        def start(self) -> None:
            # As when another thread holds the GIL, which loading Windows' certificate store does.
            time.sleep(0.2)
            super().start()

    monkeypatch.setattr(threading, "Thread", Late)
    transport = HttpTransport(ingest.url, None, lambda *a: None)
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        transport("POST", ingest.url + "/v1/batch", b"{}", {}, 0.3)
    assert time.monotonic() - started < 0.4


def test_a_hanging_ingest_costs_one_thread_no_memory_past_the_cap_and_no_time_at_close(ingest: Ingest) -> None:
    ingest.mode = "slow"
    requests: list[str] = []
    send = HttpTransport(ingest.url, None, lambda *a: None)
    c = tasalio.Client(key="tsl_sk_x", host=ingest.url, default_integrations=False, flush_at=10, max_queue_bytes=50_000, shutdown_timeout_ms=200,
                       transport=lambda *args: (requests.append(args[1]), send(*args))[1])
    for _ in range(20):
        c.track("held")
    time.sleep(0.2)
    for _ in range(3000):
        c.track("event", {"pad": "x" * 100})
    assert len(requests) == 1, "each request has a thread, so one hanging request is one thread however much is queued behind it"
    assert 0 < c._dispatcher.bytes <= 50_000
    started = time.monotonic()
    assert not c.close()
    assert time.monotonic() - started < 0.3


@pytest.mark.parametrize("stall", ["drip", "dns"])
def test_one_deadline_covers_the_whole_request(ingest: Ingest, monkeypatch: Any, stall: str) -> None:
    ingest.mode = "drip"
    if stall == "dns":
        resolve = socket.getaddrinfo
        monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: (ingest.stopped.wait(5), resolve(*a, **k))[1])
    started = time.monotonic()
    with pytest.raises(OSError):
        HttpTransport(ingest.url, None, lambda *a: None)("POST", ingest.url + "/v1/batch", b"{}", {}, 0.5)
    assert time.monotonic() - started < 0.75


def test_compressing_counts_against_the_request_deadline(monkeypatch: Any) -> None:
    timeouts: list[float] = []

    def transport(method: str, url: str, body: bytes, headers: Any, timeout: float) -> Any:
        if url.endswith("/v1/batch"):
            timeouts.append(timeout)
        return 202, {}, b"{}"

    c = tasalio.Client(key="tsl_sk_x", host="https://h", transport=transport, default_integrations=False, request_timeout_ms=500)
    compress = gzip.compress
    monkeypatch.setattr(gzip, "compress", lambda *a: (time.sleep(0.3), compress(*a))[1])
    c.track("e", {f"p{i}": "x" * 200 for i in range(10)})
    assert c.flush()
    assert timeouts and max(timeouts) <= 0.25
    c.close(100)


def test_a_heartbeat_never_waits_on_the_ingest_and_a_start_is_tried_again_before_its_finish_goes(ingest: Ingest) -> None:
    ingest.mode = "slow"
    c = tasalio.Client(key="tsl_sk_x", host=ingest.url, default_integrations=False, request_timeout_ms=500)
    started = time.monotonic()
    assert c.with_heartbeat("tok", lambda: 7) == 7
    assert time.monotonic() - started < 0.25, "the job waited for a ping"
    assert not c.flush(2000)
    assert ingest.check_ins == ["start", "start"]
    assert c._dispatcher.pending() == 2
    c.close(100)


def test_pings_made_right_before_the_process_ends_are_delivered(ingest: Ingest) -> None:
    result = run_python("""
        import tasalio
        tasalio.init()
        with tasalio.monitor("tok"):
            pass
    """, TASALIO_KEY="tsl_sk_x", TASALIO_HOST=ingest.url)
    assert ingest.check_ins == ["start", "ok"], result.stderr


def test_the_ingest_recovering_delivers_what_was_held(ingest: Ingest) -> None:
    ingest.mode = "500"
    c = tasalio.Client(key="tsl_sk_x", host=ingest.url, default_integrations=False, flush_interval_ms=50)
    c.track("held")
    assert not c.flush(300)
    ingest.mode = "ok"
    deadline = time.monotonic() + 5
    while not ingest.items and time.monotonic() < deadline:
        time.sleep(0.05)
    assert [e["name"] for e in ingest.items] == ["held"]
    c.close()


def test_a_lone_surrogate_costs_nothing_else() -> None:
    recorder = Recorder()
    c = client(recorder, before_track=lambda e: {**e, "payload": {"bad": "\ud800"}})
    c.track("fine")
    c.track("odd\udfff")
    assert c.flush()
    assert [e["name"] for e in recorder.items("/v1/batch")] == ["fine", "odd\ufffd"]
    assert recorder.items("/v1/batch")[0]["payload"] == {"bad": "\ufffd"}


def test_normalising_never_runs_app_code() -> None:
    calls: list[str] = []

    class QuerySet:
        def __repr__(self) -> str:
            calls.append("repr")
            return "<QuerySet [<User: ann>]>"

        __str__ = __repr__

    recorder = Recorder()
    c = client(recorder)
    c.track("e", {"users": QuerySet(), "by": {QuerySet(): 1}, "total": decimal.Decimal("9.99")})
    c.capture_message("m", {"context": {"users": QuerySet()}})
    c.logger.info("l", {"users": QuerySet()})
    assert c.flush()
    assert recorder.items("/v1/batch")[0]["payload"] == {"users": "[QuerySet]", "by": {"[QuerySet]": 1}, "total": "9.99"}
    assert recorder.items("/v1/errors")[0]["context"]["users"] == "[QuerySet]"
    assert attrs(recorder.items("/v1/logs")[0])["users"] == "[QuerySet]"
    assert calls == []


def test_a_fault_while_building_a_batch_is_counted_not_lost(monkeypatch: Any) -> None:
    recorder = Recorder()
    c = client(recorder)
    c.track("a")
    monkeypatch.setattr(c._dispatcher, "_build", lambda *a: (_ for _ in ()).throw(RuntimeError("broken")))
    assert not c.flush()
    monkeypatch.undo()
    c.track("b")
    assert c.flush()
    [report] = [r["body"]["client_report"] for r in recorder.requests if r["body"] and "client_report" in r["body"]]
    assert report["discarded"] == [{"reason": "send_error", "category": "event", "quantity": 1}]


def test_reentrant_enqueue_from_a_finalizer_does_not_deadlock() -> None:
    recorder = Recorder()
    c = client(recorder)

    class Logs(deque):  # type: ignore[type-arg]
        def append(self, item: Any) -> None:
            super().append(item)
            if len(self) == 1:
                c.track("from a finalizer")

    c._dispatcher.queues[next(s for s in c._dispatcher.queues if s.path == "/v1/batch")] = Logs()
    done = threading.Event()
    threading.Thread(target=lambda: (c.track("outer"), done.set()), daemon=True).start()
    assert done.wait(3)
    assert c.flush()
    assert sorted(e["name"] for e in recorder.items("/v1/batch")) == ["from a finalizer", "outer"]


def test_queued_first_when_no_thread_can_start(monkeypatch: Any) -> None:
    recorder = Recorder()
    c = client(recorder)
    c._thread = None
    monkeypatch.setattr(threading.Thread, "start", lambda self: (_ for _ in ()).throw(RuntimeError("can't create new thread at interpreter shutdown")))
    c.track("at shutdown")
    monkeypatch.undo()
    assert c.close()
    assert [e["name"] for e in recorder.items("/v1/batch")] == ["at shutdown"]


def test_threads_and_executor_jobs_get_a_copy_of_the_request_scope() -> None:
    recorder = Recorder()
    c = client(recorder, disabled_integrations=["logging", "excepthook", "asyncio", "atexit"])
    seen: dict[str, Any] = {}
    unit = c._begin({}, "GET", 2)
    c.set_user("u1")

    def in_thread() -> None:
        seen["thread"] = c.get_current_scope().user()
        c.set_user("thread-user")
        c.set_tag("from", "thread")

    t = threading.Thread(target=in_thread)
    t.start()
    t.join()
    with ThreadPoolExecutor(1) as pool:
        seen["job"] = pool.submit(lambda: (c.set_tag("job", "1"), c.get_current_scope().user())[1]).result()
        unit.finish()
        seen["outside"] = pool.submit(lambda: c.get_current_scope() is c._root).result()
    assert seen == {"thread": "u1", "job": "u1", "outside": True}
    assert unit.scope.user_id == "u1" and unit.scope.tags == {}
    assert c._root.user_id is None and c._root.tags == {}


def test_exception_groups_list_their_exceptions() -> None:
    if sys.version_info < (3, 11):
        pytest.skip("ExceptionGroup is new in 3.11")
    try:
        raise ExceptionGroup("many", [ValueError("one"), KeyError("two")])  # noqa: F821
    except Exception as error:
        chain = _errors.exceptions(error)
    assert [(e["type"], e["value"]) for e in chain] == [("ExceptionGroup", "many (2 sub-exceptions)"), ("ValueError", "one"), ("KeyError", "'two'")]


def test_in_app_on_path_boundaries() -> None:
    assert not _errors.in_app(r"C:\Python312\Lib\site-packages\django\core.py")
    assert not _errors.in_app("/usr/lib/python3/dist-packages/x.py")
    assert _errors.in_app(os.path.join(os.getcwd(), "app", "views.py"))
    assert _errors.in_app(_errors._SDK_DIR + "_app" + os.sep + "views.py")
    assert not _errors.in_app(tasalio.__file__)


def test_uwsgi_without_threads_warns(monkeypatch: Any) -> None:
    lines: list[str] = []
    logger = types.SimpleNamespace(warning=lines.append, error=lines.append, debug=lambda m: None)
    monkeypatch.setitem(sys.modules, "uwsgi", types.SimpleNamespace(opt={"master": True}))
    tasalio.Client(key="tsl_sk_x", host="http://h", transport=Recorder(), default_integrations=False, logger=logger).close()
    monkeypatch.setitem(sys.modules, "uwsgi", types.SimpleNamespace(opt={"enable-threads": True}))
    tasalio.Client(key="tsl_sk_x", host="http://h", transport=Recorder(), default_integrations=False, logger=logger).close()
    assert [line for line in lines if "enable-threads" in line] == [lines[0]] and len(lines) == 1


def test_logging_survives_dictconfig_and_sees_every_logger() -> None:
    recorder = Recorder()
    c = client(recorder, disabled_integrations=["excepthook", "threading", "asyncio", "atexit"])
    try:
        logging.config.dictConfig({"version": 1, "disable_existing_loggers": False, "root": {"level": "DEBUG", "handlers": []}})
        quiet = logging.getLogger("app.quiet")
        quiet.propagate = False
        quiet.info("not propagated")
        logging.getLogger("app").debug("too fine")
        logging.getLogger("app").info("kept")
        handler = tasalio.LoggingHandler(client=c)
        logging.getLogger().addHandler(handler)
        logging.getLogger("app").warning("once")
        logging.getLogger().removeHandler(handler)
    finally:
        c.close()
        logging.getLogger().setLevel(logging.WARNING)
    assert [r["body"]["stringValue"] for r in recorder.items("/v1/logs")] == ["not propagated", "kept", "once"]


def test_a_custom_transport_that_logs_does_not_feed_itself() -> None:
    recorder = Recorder()
    log = logging.getLogger("urllib3.connectionpool")
    log.setLevel(logging.DEBUG)

    def transport(*args: Any) -> Any:
        log.info("Starting new HTTPS connection")
        return recorder(*args)

    c = tasalio.Client(key="tsl_sk_x", host="http://h", transport=transport, disabled_integrations=["excepthook", "threading", "asyncio", "atexit"])
    c.logger.info("one")
    assert c.flush()
    c.logger.info("two")
    assert c.close()
    assert [r["body"]["stringValue"] for r in recorder.items("/v1/logs")] == ["one", "two"]


def test_hooks_never_fail_and_skip_the_repl() -> None:
    result = run_python("""
        import sys, threading, tasalio
        c = tasalio.init(key="tsl_sk_x", host="http://h", transport=lambda *a: (202, {}, b"{}"))
        c._capture = lambda *a, **k: 1 / 0
        t = threading.Thread(target=lambda: 1 / 0); t.start(); t.join()
        sys.ps1 = ">>> "
        del c._capture
        seen = []
        c._capture = lambda *a, **k: seen.append(a)
        sys.excepthook(ValueError, ValueError("typo"), None)
        print("REPL", len(seen))
    """)
    assert "REPL 0" in result.stdout and "Error in sys.excepthook" not in result.stderr, result.stderr
    assert "ZeroDivisionError: division by zero" in result.stderr


def test_unraisable_errors_are_captured() -> None:
    result = run_python("""
        import tasalio
        sent = []
        c = tasalio.init(key="tsl_sk_x", host="http://h", transport=lambda *a: (202, {}, b"{}"))
        c._capture = lambda error, *a: sent.append(str(error))
        class Leaky:
            def __del__(self): raise RuntimeError("in __del__")
        Leaky()
        print(sent)
    """)
    assert "['in __del__']" in result.stdout, result.stderr
    assert "Exception ignored" in result.stderr


def test_uvloop_task_errors_are_captured() -> None:
    pytest.importorskip("uvloop")
    result = run_python("""
        import asyncio, gc, uvloop, tasalio
        sent = []
        c = tasalio.init(key="tsl_sk_x", host="http://h", transport=lambda *a: (202, {}, b"{}"))
        c._capture = lambda error, *a: sent.append(str(error))
        async def fail(): raise KeyError("uvloop task")
        async def main():
            asyncio.get_running_loop().create_task(fail())
            await asyncio.sleep(0.01)
            gc.collect()
        uvloop.run(main())
        gc.collect()
        print(sent)
    """)
    assert "'uvloop task'" in result.stdout, result.stderr


@needs_fork
def test_a_child_forked_while_every_lock_is_held_still_sends() -> None:
    result = run_python("""
        import os, threading, tasalio
        from tasalio import _hooks
        sent = []
        def transport(method, url, body, headers, timeout):
            sent.append(url)
            return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'
        c = tasalio.init(key="tsl_sk_x", host="http://h", transport=transport)
        unit = c._begin({}, "GET", 2)
        c.set_user("parent-user")
        d = c._dispatcher
        locks = [tasalio._lock, _hooks._lock, d.lock, d.send_lock, c._sender_lock, c._close_lock]
        held, go = threading.Event(), threading.Event()
        def hold():
            for lock in locks: lock.acquire()
            held.set(); go.wait()
            for lock in locks: lock.release()
        threading.Thread(target=hold, daemon=True).start()
        held.wait()
        pid = os.fork()
        if pid == 0:
            tasalio.init()
            c.track("child")
            ok = c.flush(2000) and c.get_current_scope().user() is None and c.close(2000)
            os._exit(0 if ok and any(u.endswith("/v1/batch") for u in sent) else 3)
        go.set()
        _, status = os.waitpid(pid, 0)
        print("child", os.waitstatus_to_exitcode(status))
    """)
    assert "child 0" in result.stdout, result.stdout + result.stderr


def test_serverless_gives_each_call_its_own_scope() -> None:
    recorder = Recorder()
    use(client(recorder, flush_interval_ms=600_000))
    users = []

    @tasalio.serverless
    def handler(event: dict[str, Any], context: Any) -> None:
        users.append(tasalio.get_current_scope().user())  # type: ignore[union-attr]
        tasalio.set_user(event["user"])

    @tasalio.serverless
    async def async_handler(event: dict[str, Any], context: Any) -> str:
        tasalio.track("async")
        return "ok"

    handler({"user": "a"}, None)
    handler({"user": "b"}, None)
    assert asyncio.run(async_handler({}, None)) == "ok"
    assert users == [None, None]
    assert [e["name"] for e in recorder.items("/v1/batch")] == ["async"]


def test_serverless_continues_the_trace_and_identity_of_the_event_headers() -> None:
    recorder = Recorder()
    use(client(recorder, flush_interval_ms=600_000))

    @tasalio.serverless
    def handler(event: dict[str, Any], context: Any) -> None:
        tasalio.track("invoked")

    handler({"headers": {"traceparent": "00-0-0-00"}, "multiValueHeaders": {"Traceparent": [f"00-{'a' * 32}-{'b' * 16}-01"]},
             "cookies": ["a=1", "tsl_did=d7", "tsl_ses=s7.1.2"]}, None)
    event = recorder.items("/v1/batch")[0]
    assert (event["trace_id"], event["device_id"], event["session_id"]) == ("a" * 32, "d7", "s7")


def test_celery_expected_failures_are_not_errors() -> None:
    celery = pytest.importorskip("celery")
    import tasalio.celery

    recorder = Recorder()
    c = client(recorder)
    app = celery.Celery("t", broker="memory://", backend="cache+memory://")
    app.conf.task_always_eager = True
    tasalio.celery.setup(c)

    @app.task(name="jobs.expected", throws=(KeyError,))
    def expected() -> None:
        raise KeyError("expected")

    expected.apply()
    assert c.flush()
    assert recorder.items("/v1/errors") == []
    assert [s["status"]["code"] for s in recorder.items("/v1/traces")] == [2]


def test_starlette_5xx_from_handlers_and_websocket_errors() -> None:
    pytest.importorskip("starlette")
    from starlette.applications import Starlette
    from starlette.exceptions import HTTPException
    from starlette.middleware import Middleware
    from starlette.responses import PlainTextResponse
    from starlette.routing import Route, WebSocketRoute
    from starlette.testclient import TestClient

    from tasalio.fastapi import TasalioMiddleware

    recorder = Recorder()
    use(client(recorder))

    async def broken(request: Any) -> None:
        raise HTTPException(503, "upstream down")

    async def gone(request: Any) -> None:
        raise HTTPException(404)

    async def mapped(request: Any) -> None:
        raise LookupError("mapped to 500")

    async def socket_fails(ws: Any) -> None:
        await ws.accept()
        raise RuntimeError("websocket boom")

    app = Starlette(routes=[Route("/broken", broken), Route("/gone", gone), Route("/mapped", mapped), WebSocketRoute("/ws", socket_fails)],
                    middleware=[Middleware(TasalioMiddleware)],
                    exception_handlers={LookupError: lambda request, error: PlainTextResponse("no", 500)})
    web = TestClient(app, raise_server_exceptions=False)
    assert [web.get(p).status_code for p in ("/broken", "/gone", "/mapped")] == [503, 404, 500]
    with pytest.raises(RuntimeError), web.websocket_connect("/ws") as ws:
        ws.receive_text()
    assert tasalio.flush()
    values = sorted(e["exceptions"][0]["value"] for e in recorder.items("/v1/errors"))
    assert "upstream down" in values[0] and values[1:] == ["mapped to 500", "websocket boom"]


def test_wsgi_file_wrapper_is_handed_back_untouched() -> None:
    from tasalio.wsgi import TasalioMiddleware

    class FileWrapper:
        def __init__(self, f: Any, size: int = 8192) -> None:
            self.f = f

    recorder = Recorder()
    c = client(recorder)
    body = FileWrapper(None)
    app = TasalioMiddleware(lambda environ, start: (start("200 OK", []), body)[1], c)
    assert app({"REQUEST_METHOD": "GET", "PATH_INFO": "/f", "wsgi.file_wrapper": FileWrapper}, lambda *a: None) is body
    assert c.flush()
    assert attrs(recorder.items("/v1/traces")[0])["http.response.status_code"] == 200


def test_a_connection_error_still_ends_the_outgoing_span() -> None:
    import urllib.request

    recorder = Recorder()
    c = client(recorder)
    unit = c._begin({}, "GET", 2)
    with pytest.raises(OSError):
        urllib.request.urlopen(closed_port() + "/x", timeout=2)
    unit.finish()
    assert c.flush()
    [outgoing] = [s for s in recorder.items("/v1/traces") if s["kind"] == 3]
    assert outgoing["status"]["code"] == 2


def test_proxy_from_the_environment(monkeypatch: Any, ingest: Ingest) -> None:
    import urllib.parse

    monkeypatch.setenv("HTTPS_PROXY", "http://user:p%40ss@proxy.local:3128")
    monkeypatch.setenv("NO_PROXY", "skip.local")
    assert _proxy(urllib.parse.urlsplit("https://in.example.com")) == ("proxy.local", 3128, "Basic dXNlcjpwQHNz")
    assert _proxy(urllib.parse.urlsplit("https://skip.local")) is None
    monkeypatch.setenv("HTTP_PROXY", ingest.url)
    transport = HttpTransport("http://ingest.invalid", None, lambda *a: None)
    status, _, _ = transport("POST", "http://ingest.invalid/v1/batch", b'{"batch":[{"name":"via proxy"}]}', {}, 5)
    assert status == 202 and ingest.items == [{"name": "via proxy"}]


def test_ca_certs_from_option_then_environment(monkeypatch: Any, tmp_path: Any) -> None:
    said: list[str] = []
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(tmp_path / "env.pem"))
    assert HttpTransport("https://h", None, lambda *a: None).ca_certs == str(tmp_path / "env.pem")
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "ssl.pem"))
    assert HttpTransport("https://h", None, lambda *a: None).ca_certs == str(tmp_path / "ssl.pem")
    transport = HttpTransport("https://h", str(tmp_path / "missing.pem"), lambda *a: said.append(a[2]))
    assert transport._ssl() is not None and "missing.pem" in said[0]


def test_public_api() -> None:
    import inspect

    assert sorted(tasalio.__all__) == sorted([
        "SPEC", "VERSION", "Client", "Heartbeat", "LoggingHandler", "Scope", "Span", "add_breadcrumb", "capture_exception", "capture_message",
        "check_in", "close", "enter_scope", "flush", "get_client", "get_current_scope", "identify", "init", "logger", "monitor",
        "register", "reset", "scope_from_request", "serverless", "set_context", "set_tag", "set_tags", "set_traits", "set_user",
        "shutdown", "start_heartbeat", "start_span", "track", "unregister", "unset_traits", "with_heartbeat", "with_scope",
    ])
    public = sorted(n for n in vars(tasalio.Client) if not n.startswith("_"))
    assert public == ["add_breadcrumb", "capture_exception", "capture_message", "check_in", "close", "enter_scope", "flush",
                      "get_current_scope", "identify", "register", "reset", "scope_from_request", "set_context", "set_tag",
                      "set_tags", "set_traits", "set_user", "shutdown", "start_heartbeat", "start_span", "track", "unregister", "unset_traits",
                      "with_heartbeat", "with_scope"]
    assert str(inspect.signature(tasalio.init)) == "(options: 'object' = None, **kwargs: 'Any') -> 'Client'"
    assert str(inspect.signature(tasalio.flush)) == "(timeout_ms: 'object' = None) -> 'bool'"


@needs_fork
def test_gevent_worker_forked_from_a_preloaded_master() -> None:
    pytest.importorskip("gevent")
    result = run_python("""
        import os, time, gevent, tasalio
        sent = []
        def transport(method, url, body, headers, timeout):
            time.sleep(0.05)
            sent.append(url)
            return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'
        c = tasalio.init(key="tsl_sk_x", host="http://h", transport=transport, flush_at=1)
        c.track("master")
        pid = os.fork()
        if pid == 0:
            from gevent import monkey; monkey.patch_all()
            ticks = []
            def tick():
                for _ in range(20): ticks.append(time.monotonic()); gevent.sleep(0.01)
            def work():
                for i in range(5): c.track("worker")
                return c.flush(3000)
            t, w = gevent.spawn(tick), gevent.spawn(work)
            gevent.joinall([t, w], timeout=5)
            gaps = max(b - a for a, b in zip(ticks, ticks[1:]))
            os._exit(0 if w.value and len(ticks) == 20 and gaps < 0.5 else 3)
        _, status = os.waitpid(pid, 0)
        print("child", os.waitstatus_to_exitcode(status))
    """)
    assert "child 0" in result.stdout, result.stdout + result.stderr


def test_an_otlp_403_holds_logs_for_an_hour_and_stops_nothing() -> None:
    recorder = Recorder()
    answers = [(403, {}, b"")]

    def transport(*args: Any) -> Any:
        path = args[1].split("://", 1)[1].split("/", 1)[1]
        return answers.pop() if path == "v1/logs" and answers else recorder(*args)

    c = tasalio.Client(key="tsl_sk_test", host="https://ingest.test", transport=transport, default_integrations=False)
    clock = [0.0]
    c._dispatcher.now = lambda: clock[0]  # type: ignore[method-assign]
    c.logger.info("first")
    c.track("still_sent")
    c.flush()
    c.logger.info("second")
    c.flush()
    assert recorder.items("/v1/logs") == [] and [e["name"] for e in recorder.items("/v1/batch")] == ["still_sent"]
    clock[0] = 3601.0
    assert c.flush()
    assert [r["body"]["stringValue"] for r in recorder.items("/v1/logs")] == ["first", "second"]


def test_remote_config_restores_the_code_s_own_values_never_above_them() -> None:
    c = client(Recorder(), event_sample_rate=0.5)
    c._apply_config({"enabled": False})
    assert not c._active
    c._apply_config({"services": {"logs": False}, "event_sample_rate": 0.1, "error_sample_rate": 0.2})
    assert c._active and not c.products["logs"] and c.rates["events"] == 0.1 and c.rates["errors"] == 0.2
    c._apply_config({"event_sample_rate": 1.0})
    assert c.products["logs"] and c.rates["events"] == 0.5 and c.rates["errors"] == 1.0
    c.logger.info("back")
    assert c.flush() and c._dispatcher.paused == set()


def test_a_worker_draining_after_each_job_sends_a_lone_report_once_a_minute() -> None:
    recorder = Recorder()
    c = client(recorder, event_sample_rate=0.0)
    for _ in range(3):
        c.track("sampled_out")
        c._flush_job()
    assert recorder.paths().count("/v1/batch") == 1
    assert c.flush() and recorder.paths().count("/v1/batch") == 2



def test_exit_closes_every_client_within_one_deadline() -> None:
    result = run_python("""
        import time, tasalio
        def hang(method, url, body, headers, timeout):
            time.sleep(timeout)
            return 0, {}, b""
        for _ in range(3):
            tasalio.Client(key="tsl_sk_test", host="https://ingest.test", transport=hang, shutdown_timeout_ms=300).track("pending")
        print(time.monotonic())
    """)
    started = float(result.stdout.strip())
    assert result.returncode == 0 and time.monotonic() - started < 0.75, result.stderr
