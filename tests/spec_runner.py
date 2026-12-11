"""Runs the shared spec fixtures against the public API with a scripted in-process transport."""
from __future__ import annotations

import asyncio
import email.utils
import gzip
import http.client
import io
import json
import logging
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import types
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

import tasalio
from tasalio.asgi import TasalioMiddleware as AsgiMiddleware
from tasalio.wsgi import TasalioMiddleware as WsgiMiddleware

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = json.loads((ROOT / "tasalio-spec.json").read_text(encoding="utf-8"))
FIXTURES = ROOT / "spec" / "fixtures"
NO_METHOD = object()
SECRET = "paid with xyz_sk_4eC39HqLyjWDarjtT1zdp7dc"
ENDING = ("signal", "crash")


def load(name: str) -> list[dict[str, Any]]:
    data = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    return list(data.get("scenarios") or data.get("cases") or [])


class Script:
    """The scripted ingest: plays `respond` in order, records every request."""

    def __init__(self, respond: list[dict[str, Any]] | None = None, config: Any = None, config_status: int | None = None,
                 hang: bool = False, throws: bool = False, sink: str | None = None) -> None:
        self.respond = list(respond or [])
        self.config = config
        self.config_status = config_status
        self.hang = hang
        self.throws = throws
        self.chatty = False
        self.sink = sink
        self.requests: list[dict[str, Any]] = []
        self.lock = threading.Lock()

    def __call__(self, method: str, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> tuple[int, dict[str, str], bytes]:
        if self.throws:
            raise RuntimeError("transport throws")
        if self.hang:
            time.sleep(timeout)
            raise TimeoutError("unreachable")
        if self.chatty:
            logging.getLogger("http.chatty").debug("%s %s", method, url)
        parts = urllib.parse.urlsplit(url)
        path = parts.path.rstrip("/")
        if path == "/v1/config":
            status = self.config_status or 200
            return status, {"Cache-Control": "max-age=60"}, json.dumps(self.config or {}).replace('"$lib"', '"tasalio-python"').encode()
        if headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        text = body.decode("utf-8", "replace")
        try:
            parsed: Any = json.loads(text) if text else None
        except ValueError:
            parsed = text
        with self.lock:
            request = {"path": path, "query": dict(urllib.parse.parse_qsl(parts.query)), "headers": dict(headers), "body": parsed,
                       "raw": body.decode("latin-1")}
            self.requests.append(request)
            if self.sink:
                with open(self.sink, "a", encoding="utf-8") as out:
                    out.write(json.dumps(request) + "\n")
            index = next((i for i, r in enumerate(self.respond) if not r.get("endpoint") or r["endpoint"] == path), None)
            response = self.respond.pop(index) if index is not None else None
        if response is None:
            if path.startswith("/v1/check-ins"):
                return 200, {}, b'{"ok":true}'
            if path in ("/v1/logs", "/v1/traces"):
                return 200, {}, b"{}"
            items = (parsed or {}).get("batch") or (parsed or {}).get("errors") or [] if isinstance(parsed, dict) else []
            return 202, {}, json.dumps({"received": len(items), "rejected": 0, "errors": []}).encode()
        # Long enough to prove the caller did not wait for it, short enough to keep the suite quick.
        time.sleep(min(response.get("delayMs", 0), 300) / 1000)
        rendered = {k: _render_header(v) for k, v in (response.get("headers") or {}).items()}
        payload = response.get("body")
        return int(response["status"]), rendered, json.dumps(payload).encode() if payload is not None else b""


def _render_header(value: str) -> str:
    found = re.fullmatch(r"<<now\+(\d+)s as HTTP-date>>", value)
    return email.utils.formatdate(time.time() + int(found.group(1)), usegmt=True) if found else value


class Lines(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.lines: list[tuple[str, str]] = []

    def emit(self, record: logging.LogRecord) -> None:
        level = {"WARNING": "warn", "CRITICAL": "error"}.get(record.levelname, record.levelname.lower())
        self.lines.append((level, record.getMessage()))


class ThrowingLogger:
    def __getattr__(self, name: str) -> Any:
        def fail(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("logger throws")

        return fail


def hostile(kind: str) -> Any:
    if kind == "cycle":
        value: dict[str, Any] = {"a": {"b": None}}
        value["a"]["b"] = value
        return value
    if kind == "throwing_accessor":
        return Throwing()
    if kind == "self_replicating":
        return Replicating()
    if kind == "no_json_form":
        return {"nan": float("nan"), "inf": float("inf"), "fn": lambda: 1, "obj": object(), "raw": b"\xff", "set": {1, 2}, "c": 1j}
    if kind == "deep":
        deep: dict[str, Any] = {}
        node = deep
        for _ in range(20_000):
            node["d"] = {}
            node = node["d"]
        return deep
    if kind == "huge":
        return "x" * 5_000_000
    if kind == "bad_text":
        return "bad \ud800 text"
    if kind == "side_effect":
        return SideEffect()
    if kind == "huge_sql":
        return "SELECT * FROM t WHERE note = '" + "x" * 1_000_000 + "' AND id = 7"
    if kind == "huge_stack":
        return huge_stack()
    if kind == "null":
        return None
    if kind == "integer":
        return 42
    if kind == "object":
        return {}
    if kind == "list_of_null":
        return [None]
    if kind == "framework_proxy":
        return pytest.importorskip("flask").request
    raise ValueError(kind)


class SideEffect:
    """Every way Python runs an object's own code when it is printed, read or converted."""

    calls = 0

    def _run(self, *args: Any) -> Any:
        SideEffect.calls += 1
        raise RuntimeError("the SDK ran app code")

    __repr__ = __str__ = __format__ = __getattr__ = __iter__ = __len__ = __bool__ = __int__ = __float__ = __index__ = __getitem__ = _run


def huge_stack() -> Exception:
    """An error thrown from a source file that is one 10 MB line."""
    with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as source:
        source.write("x" * 10_000_000)
    try:
        exec(compile("raise ValueError('boom')", source.name, "exec"), {"__name__": "huge"})
    except ValueError as error:
        return error
    raise AssertionError("unreachable")


class Throwing(Mapping[str, Any]):
    def __getitem__(self, key: str) -> Any:
        raise RuntimeError("accessor throws")

    def __iter__(self) -> Any:
        return iter(["x"])

    def __len__(self) -> int:
        return 1

    def __repr__(self) -> str:
        raise RuntimeError("repr throws")

    __str__ = __repr__


class Replicating(Mapping[str, Any]):
    def __getitem__(self, key: str) -> Any:
        return Replicating()

    def __iter__(self) -> Any:
        return iter(["again"])

    def __len__(self) -> int:
        return 1


def render(value: Any) -> Any:
    if isinstance(value, str):
        value = re.sub(r"repeat\(([^,()]*),(\d+)\)", lambda m: m.group(1) * int(m.group(2)), value).replace("$key", "tsl_sk_default")
        found = re.fullmatch(r"(error|hostile|props|bigint)\((.*)\)", value, re.S)
        if found:
            kind, arg = found.groups()
            if kind == "error":
                return Exception(arg)
            if kind == "hostile":
                return hostile(arg)
            if kind == "props":
                return {f"p{i}": "v" for i in range(int(arg))}
            return int(arg)
        return value
    if isinstance(value, list):
        return [render(v) for v in value]
    if isinstance(value, dict):
        return {k: render(v) for k, v in value.items()}
    return value


def snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


OPTION_NAMES = {"flushInterval": "flush_interval_ms"}
ID_KEYS = {"userId": "user_id", "deviceId": "device_id", "sessionId": "session_id", "eventId": "event_id", "runId": "run_id",
           "durationMs": "duration_ms", "intervalMs": "interval_ms"}


def ids(value: Any) -> Any:
    return {ID_KEYS.get(k, k): v for k, v in value.items()} if isinstance(value, dict) else value


class Run:
    def __init__(self, case: dict[str, Any], heartbeats: bool = False, sink: str | None = None) -> None:
        self.case = case
        self.lines = Lines()
        self.host_requests: list[dict[str, Any]] = []
        self.clients: dict[str, tasalio.Client] = {}
        self.scripts: dict[str, Script] = {}
        self.closing: dict[str, Any] = {}
        self.ordered = heartbeats
        self.clock = [0.0] if heartbeats or '"advance"' in json.dumps(case) else None
        self.child = sink is not None
        self.undo: list[Any] = []
        self.heartbeat: Any = None
        raw = render(case.get("options", {}))
        names = case.get("clients") or ["default"]
        for i, name in enumerate(names):
            script = Script(case.get("respond") if i == 0 else None, case.get("config"), case.get("configStatus"), sink=sink)
            self.scripts[name] = script
            self.clients[name] = self._client(raw, script, f"tsl_sk_{name}")
        self.default = names[0]

    def restore(self) -> None:
        for undo in reversed(self.undo):
            undo()

    def environ(self, values: dict[str, str]) -> None:
        before = {name: os.environ.get(name) for name in values}
        os.environ.update(values)
        self.undo.append(lambda: [os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v) for k, v in before.items()])

    def unresolvable(self) -> None:
        """Name resolution that never answers, under the SDK's own transport."""
        released = threading.Event()
        original = socket.getaddrinfo

        def never(*args: Any, **kwargs: Any) -> Any:
            released.wait(30)
            raise socket.gaierror("no answer")

        socket.getaddrinfo = never  # type: ignore[assignment]
        self.undo.append(lambda: (released.set(), setattr(socket, "getaddrinfo", original)))

    def _client(self, raw: Any, script: Script, key: str) -> tasalio.Client:
        logger = logging.getLogger(f"tasalio-test-{id(self)}")
        logger.propagate = False
        logger.handlers = [self.lines]
        logger.setLevel(logging.DEBUG)
        if raw is None:
            return tasalio.Client(None)
        holder: dict[str, Any] = {}
        options: dict[str, Any] = {
            "key": key, "host": "https://ingest.test", "transport": script, "logger": logger,
            "disabled_integrations": ["logging", "excepthook", "threading", "asyncio", "atexit", "signals"],
        }
        if self.ordered:
            options["shutdown_timeout_ms"] = 10_000
        if self.child:
            # Only the flush the ending itself causes may send.
            options.update(disabled_integrations=["logging"], flush_at=1_000_000, flush_interval_ms=3_600_000)
        for name, value in raw.items():
            if name == "hooks":
                options.update(hooks(value, holder))
            elif name == "$env":
                self.environ(value)
            elif name == "$runtime":
                script.hang = value == "unreachableHost"
                script.chatty = value == "chattyHttp"
                if value == "unresolvableHost":
                    del options["transport"]
                    self.unresolvable()
            elif name == "logger" and value == "hooked":
                options["logger"] = logging.getLogger("app.sdk")
                options["disabled_integrations"].remove("logging")
                for hooked in ("app.sdk", "http.chatty"):
                    logging.getLogger(hooked).setLevel(logging.DEBUG)
            elif name == "logger" and value == "throws":
                options["logger"] = ThrowingLogger()
            elif name == "transport" and value == "throws":
                script.throws = True
            elif name == "onError":
                continue
            elif name == "initialScope":
                options["initial_scope"] = ids(value)
            else:
                options[OPTION_NAMES.get(name, snake(name))] = value
        client = holder["client"] = tasalio.Client(options)
        if "config" in self.case or "configStatus" in self.case:
            client._config_loaded.wait(3)
        if self.clock is not None and client._active:
            clock = self.clock
            client._dispatcher.now = lambda: clock[0]  # type: ignore[method-assign]
            client._dispatcher.sleep = lambda seconds: clock.__setitem__(0, clock[0] + seconds)  # type: ignore[method-assign]
        return client

    def client(self, name: str | None) -> tasalio.Client:
        return self.clients[name or self.default]

    async def steps(self, steps: list[dict[str, Any]]) -> Any:
        for step in steps:
            if step["do"] == "value":
                return render(step["args"][0])
            if step["do"] == "throw":
                raise Exception(step["args"][0])
            await self.step(step)
        return None

    def callback(self, step: dict[str, Any]) -> Any:
        nested = step.get("steps") or []

        async def fn() -> Any:
            return await self.steps(nested)

        return fn

    async def step(self, step: dict[str, Any]) -> None:
        if step.get("capability", "common") not in MANIFEST["capabilities"]:
            return
        started = time.monotonic()
        try:
            result = await self.call(step)
        except Exception as error:
            if "throws" in step:
                assert str(error) == step["throws"], f"{step['do']} threw {error!r}"
                return
            raise
        if result is NO_METHOD:
            return
        if "withinMs" in step:
            elapsed = (time.monotonic() - started) * 1000
            assert elapsed <= step["withinMs"], f"{step['do']} blocked {elapsed:.0f} ms"
        assert "throws" not in step, f"{step['do']} did not throw"
        if "returns" in step:
            assert result == step["returns"], f"{step['do']} returned {result!r}, wanted {step['returns']!r}"

    async def call(self, step: dict[str, Any]) -> Any:
        do = step["do"]
        client = self.client(step.get("client"))
        args = render(step.get("args") or [])
        if do == "yield":
            await asyncio.sleep(0)
            return None
        if do == "parallel":
            await asyncio.gather(*(self.steps(branch) for branch in step["branches"]))
            return None
        if do == "repeat":
            for _ in range(args[0]):
                await self.steps(step["steps"])
            return None
        if do in ("withScope", "enterScope", "startSpan", "withHeartbeat"):
            method = getattr(client, snake(do))
            if "steps" in step or do in ("startSpan", "withHeartbeat"):
                fn = self.callback(step)
            else:
                fn = args[-1] if args else None
            positional = args[:1] if do in ("startSpan", "withHeartbeat") else []
            given = args[1] if do in ("startSpan", "withHeartbeat") and len(args) > 1 else None
            result = method(*positional, fn, **({"attributes": given["attributes"]} if do == "startSpan" and given else {"options": given} if given else {}))
            return await result if asyncio.iscoroutine(result) else result
        if do == "startHeartbeat":
            self.heartbeat = client.start_heartbeat(args[0], ids(args[1]) if len(args) > 1 else None)
            return None
        if do in ("heartbeat.tick", "heartbeat.stop"):
            getattr(self.heartbeat, do.split(".")[1])()
            return None
        if do == "advance":
            assert self.clock is not None
            for _ in range(args[0] // 1000):
                self.clock[0] += 1
                client._beat()
                await asyncio.to_thread(client._send_due)
            return None
        if do == "scheduledJob":
            await asyncio.to_thread(self.scheduled_job, client, step["steps"], *args)
            return None
        if do == "query":
            return await self.request(client, {"do": "request", "steps": [{"do": "sql", "args": args, "withinMs": step.get("withinMs")}]}, [{}])
        if do == "sql":
            from tasalio import django

            previous, tasalio._client = tasalio._client, client
            try:
                django._query(lambda *a: None, args[0], None, False, {"connection": types.SimpleNamespace(vendor="sqlite")})
            finally:
                tasalio._client = previous
            return None
        if do == "scope":
            scope = client.get_current_scope()
            for nested in step["steps"]:
                getattr(scope, snake(nested["do"]), lambda *a: None)(*render(nested.get("args") or []))
            return None
        if do in ("request", "requestThatThrows"):
            return await self.request(client, step, args)
        if do == "hostFetch":
            self.host_fetch(args[0], args[1] if len(args) > 1 else {})
            return None
        if do == "close" and step.get("await") is False:
            thread = threading.Thread(target=lambda: self.closing.__setitem__("result", client.close()))
            self.closing["thread"] = thread
            thread.start()
            while not client._closed:
                time.sleep(0.001)
            return None
        if do == "awaitClose":
            self.closing["thread"].join()
            return self.closing["result"]
        if do.startswith("logger."):
            return getattr(client.logger, do.split(".")[1])(*args)
        if do in ("track", "identify", "checkIn") and len(args) > 2:
            args[-1] = ids(args[-1])
        if do in ("captureException", "captureMessage") and len(args) > 1:
            args[1] = ids(args[1])
        method = getattr(client, snake(do), None)
        if method is None:
            return NO_METHOD
        return await asyncio.to_thread(method, *args) if do in ("flush", "close") else method(*args)

    def scheduled_job(self, client: tasalio.Client, steps: list[dict[str, Any]], name: str, schedule: Any, named: str | None = None) -> None:
        """One run of a job of an APScheduler scheduler, to its end."""
        pytest.importorskip("apscheduler")
        import datetime

        from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
        from apscheduler.schedulers.background import BackgroundScheduler
        from apscheduler.triggers.cron import CronTrigger
        from apscheduler.triggers.interval import IntervalTrigger

        import tasalio.apscheduler

        def job() -> Any:
            return asyncio.run(self.steps(steps))

        done = threading.Event()
        scheduler = BackgroundScheduler(timezone="UTC")
        tasalio.apscheduler.setup(scheduler, client)
        scheduler.add_listener(lambda event: done.set(), EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)
        trigger = IntervalTrigger(seconds=schedule["every"]) if isinstance(schedule, dict) else CronTrigger.from_crontab(schedule, timezone="UTC")
        fn = tasalio.apscheduler.heartbeat(named)(job) if named else job
        scheduler.add_job(fn, trigger, name=name, next_run_time=datetime.datetime.now(datetime.timezone.utc), misfire_grace_time=None)
        scheduler.start()
        try:
            assert done.wait(10), f"the job {name!r} did not run"
        finally:
            scheduler.shutdown(wait=True)

    async def request(self, client: tasalio.Client, step: dict[str, Any], args: list[Any]) -> Any:
        spec = args[0] if args and isinstance(args[0], dict) and args[0] else {"method": "GET", "route": "/", "path": "/"}
        failure = Exception(args[0]) if step["do"] == "requestThatThrows" else None
        ran = []

        async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
            scope["route"] = types.SimpleNamespace(path=spec.get("route", "/"))
            ran.append(True)
            await self.steps(step.get("steps") or [])
            if failure is not None:
                raise failure
            await send({"type": "http.response.start", "status": spec.get("status", 200), "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        sent: list[Any] = []

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b""}

        async def send(message: Any) -> None:
            sent.append(message)

        scope = {
            "type": "http", "method": spec.get("method", "GET"), "path": spec.get("path", "/"), "scheme": "https",
            "headers": [(k.lower().encode(), str(v).encode()) for k, v in (spec.get("headers") or {}).items()],
            "server": ("app.test", 443), "query_string": b"",
        }
        try:
            await AsgiMiddleware(app, client=client)(scope, receive, send)
        except Exception as error:
            assert error is failure, f"the middleware raised {error!r}, not the app's error"
        else:
            assert failure is None and sent, "the app's response was not sent"
        assert ran, "the app did not run"
        if not args:
            self.wsgi(client, failure)
        return None

    def wsgi(self, client: tasalio.Client, failure: Exception | None) -> None:
        def app(environ: Any, start_response: Any) -> Any:
            if failure is not None:
                raise failure
            start_response("200 OK", [("Content-Type", "text/plain")])
            return [b"ok"]

        started: list[Any] = []
        try:
            body = WsgiMiddleware(app, client=client)({"REQUEST_METHOD": "GET", "PATH_INFO": "/", "HTTP_HOST": "app.test"}, lambda *a: started.append(a))
            assert b"".join(body) == b"ok" and started
            body.close()  # type: ignore[attr-defined]
        except Exception as error:
            assert error is failure

    def host_fetch(self, url: str, sent: dict[str, str]) -> None:
        parts = urllib.parse.urlsplit(url)
        connection = http.client.HTTPSConnection(parts.hostname or "", parts.port or 443)
        sock = FakeSocket()
        connection.sock = sock  # type: ignore[assignment]
        connection.request("GET", parts.path or "/", headers=sent)
        connection.getresponse().read()
        head = sock.sent.split(b"\r\n\r\n")[0].decode().split("\r\n")[1:]
        names = [line.split(":", 1)[0].lower() for line in head]
        assert len(names) == len(set(names)), f"a header was sent twice: {head}"
        headers = {line.split(":", 1)[0].lower(): line.split(":", 1)[1].strip() for line in head}
        self.host_requests.append({"url": url, "headers": headers})


class FakeSocket:
    def __init__(self) -> None:
        self.sent = b""

    def sendall(self, data: bytes) -> None:
        self.sent += data

    def makefile(self, mode: str) -> io.BytesIO:
        return io.BytesIO(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")

    def close(self) -> None:
        pass


def hooks(kind: str, holder: dict[str, Any]) -> dict[str, Any]:
    if kind == "addSecret":
        def note(event: dict[str, Any]) -> dict[str, Any]:
            event["payload"]["note"] = SECRET
            return event

        def value(error: dict[str, Any]) -> dict[str, Any]:
            error["exceptions"][0]["value"] = SECRET
            return error

        return {"before_track": note, "before_send": value}
    if kind == "reentrant":
        def again(record: dict[str, Any]) -> dict[str, Any]:
            client = holder["client"]
            client.track("from_a_hook")
            client.capture_message("from a hook")
            assert client.flush() is False
            return record

        return {"before_track": again, "before_send": again}
    if kind == "poisonProperty":
        def poison(event: dict[str, Any]) -> dict[str, Any]:
            if event.get("name") == "poison":
                event["bad"] = object()
            return event

        return {"before_track": poison}
    if kind == "allThrow":
        def fail(item: Any) -> Any:
            raise RuntimeError("hook throws")

        return {name: fail for name in ("before_send", "before_track", "before_breadcrumb", "before_send_log", "before_send_span")}
    raise ValueError(kind)


def flat(value: Any) -> Any:
    if not isinstance(value, dict):
        return value
    if "stringValue" in value:
        return value["stringValue"]
    if "intValue" in value:
        return int(value["intValue"])
    for key in ("boolValue", "doubleValue"):
        if key in value:
            return value[key]
    return value


def attributes(items: list[dict[str, Any]] | None) -> dict[str, Any]:
    return {a["key"]: flat(a["value"]) for a in items or []}


def wire(script: Script) -> list[dict[str, Any]]:
    """Every record sent, as {endpoint, kind, item}."""
    out = []
    for request in script.requests:
        path, body = request["path"], request["body"]
        if path == "/v1/check-ins":
            out.append({"endpoint": path, "kind": "checkIn", "item": body})
        elif path.startswith("/v1/check-ins/"):
            token, _, signal = path[len("/v1/check-ins/"):].partition("/")
            out.append({"endpoint": "ping", "kind": "ping", "item": {
                "token": token, "signal": signal, "rid": request["query"].get("rid"), "body": body if isinstance(body, str) else "",
                "authorization": request["headers"].get("Authorization")}})
        elif path == "/v1/batch":
            out += [{"endpoint": path, "kind": "item", "item": i} for i in body.get("batch") or []]
            out += [{"endpoint": path, "kind": "identify", "item": i} for i in body.get("identify") or []]
        elif path == "/v1/errors":
            out += [{"endpoint": path, "kind": "item", "item": i} for i in body.get("errors") or []]
        elif path in ("/v1/logs", "/v1/traces"):
            group, inner, records = ("resourceLogs", "scopeLogs", "logRecords") if path == "/v1/logs" else ("resourceSpans", "scopeSpans", "spans")
            for resource in body.get(group) or []:
                for scope in resource.get(inner) or []:
                    for record in scope.get(records) or []:
                        item = dict(record, attributes=attributes(record.get("attributes")), resource=attributes(resource["resource"]["attributes"]))
                        if path == "/v1/logs":
                            item["body"] = flat(record.get("body"))
                        out.append({"endpoint": path, "kind": "item", "item": item})
    return out


def records_in(request: dict[str, Any]) -> int:
    body = request["body"]
    if not isinstance(body, dict):
        return 0
    if request["path"] in ("/v1/batch", "/v1/errors"):
        return len(body.get("batch") or []) + len(body.get("identify") or []) + len(body.get("errors") or [])
    return 1


def match(expected: Any, actual: Any, memory: dict[str, Any]) -> bool:
    if expected is None:
        return actual in (None, "", [], {})
    if expected == "any":
        return actual not in (None, "", [], {})
    if isinstance(expected, dict):
        if set(expected) == {"contains"}:
            return isinstance(actual, str) and expected["contains"] in actual
        if set(expected) == {"pattern"}:
            return isinstance(actual, str) and re.search(expected["pattern"], actual) is not None
        if set(expected) == {"equals"}:
            return actual == memory.get(expected["equals"])
        if not isinstance(actual, dict):
            return False
        # Header names compare without case; no other key differs only by case.
        lowered = {k.lower(): v for k, v in actual.items() if isinstance(k, str)}
        return all(match(v, actual.get(k, lowered.get(k.lower())), memory) for k, v in expected.items())
    if isinstance(expected, list):
        return isinstance(actual, list) and len(actual) >= len(expected) and all(match(e, a, memory) for e, a in zip(expected, actual, strict=False))
    return bool(expected == actual)


def check(run: Run) -> None:
    expect = run.case.get("expect") or {}
    memory: dict[str, Any] = {}
    sent = {name: wire(script) for name, script in run.scripts.items()}

    def candidates(entry: dict[str, Any], after: int = -1) -> list[tuple[int, dict[str, Any]]]:
        records = list(enumerate(sent[entry.get("client") or run.default]))[after + 1:]
        for kind in ("checkIn", "ping"):
            if kind in entry:
                return [(i, r["item"]) for i, r in records if r["kind"] == kind and match(entry[kind], r["item"], memory)]
        kind = "identify" if "identify" in entry else "item"
        want = entry.get(kind, {})
        return [(i, r["item"]) for i, r in records if r["endpoint"] == entry.get("endpoint") and r["kind"] == kind and match(want, r["item"], memory)]

    last = -1
    for entry in expect.get("sent") or []:
        found = None
        for index, item in candidates(entry, last if run.ordered else -1):
            if any(item.get(f) is None or item.get(f) != memory.get(label) for f, label in (entry.get("same") or {}).items()):
                continue
            if any(not item.get(f) or item.get(f) == memory.get(label) for f, label in (entry.get("differs") or {}).items()):
                continue
            limit = entry.get("maxTopLevelKeys")
            if limit and len(set().union(*(set(item.get(f) or {}) for f in limit["of"]))) > limit["max"]:
                continue
            found, last = item, index
            break
        assert found is not None, f"not sent: {json.dumps(entry)}\nsent: {json.dumps(sent, default=str)[:1500]}"
        for field, label in (entry.get("capture") or {}).items():
            memory[label] = found.get(field)
    for entry in expect.get("notSent") or []:
        assert not candidates(entry), f"sent but should not be: {json.dumps(entry)}"
    for endpoint, count in (expect.get("requests") or {}).items():
        actual = sum(1 for r in run.scripts[run.default].requests if r["path"] == endpoint and records_in(r) > 0)
        assert actual == count, f"{endpoint}: {actual} requests, wanted {count}"
    for message, count in (expect.get("errorCount") or {}).items():
        actual = sum(1 for r in sent[run.default] if r["endpoint"] == "/v1/errors" and r["item"]["exceptions"][0]["value"] == message)
        assert actual == count, f"{message!r} sent {actual} times, wanted {count}"
    if expect.get("report"):
        totals: dict[tuple[str, str], int] = {}
        for request in run.scripts[run.default].requests:
            body = request["body"] if isinstance(request["body"], dict) else {}
            for d in (body.get("client_report") or {}).get("discarded") or []:
                totals[(d["reason"], d["category"])] = totals.get((d["reason"], d["category"]), 0) + d["quantity"]
        for want in expect["report"]:
            got = totals.get((want["reason"], want["category"]), 0)
            assert got == want["quantity"] if "quantity" in want else got > 0, f"report {want}, got {totals}"
    for want in expect.get("hostRequests") or []:
        assert any(r["url"] == want["url"] and match(want.get("headers") or {}, r["headers"], memory) for r in run.host_requests), \
            f"host request {want} not made as expected: {run.host_requests}"
    logged = expect.get("logged")
    levels = [level for level, _ in run.lines.lines]
    if isinstance(logged, list):
        for level in logged:
            assert level in levels, f"nothing logged at {level}: {run.lines.lines}"
    elif isinstance(logged, dict):
        assert levels.count(logged["level"]) == logged["count"], f"logged {run.lines.lines}"
    if "spanCount" in expect:
        spans = sum(1 for r in sent[run.default] if r["endpoint"] == "/v1/traces")
        assert spans == expect["spanCount"], f"{spans} spans sent"
    requests = [r for script in run.scripts.values() for r in script.requests]
    for secret in expect.get("neverSent") or []:
        secret = secret.replace("$key", "tsl_sk_default")
        leaked = [r["path"] for r in requests if secret in r["raw"] or secret in json.dumps(r["body"], ensure_ascii=False)]
        assert not leaked, f"{secret!r} was sent to {leaked}"
    for endpoint, count in (expect.get("itemCount") or {}).items():
        actual = sum(1 for r in sent[run.default] if r["endpoint"] == endpoint and r["kind"] == "item")
        assert actual == count, f"{endpoint}: {actual} items, wanted {count}"
    for endpoint, want in (expect.get("bodies") or {}).items():
        bodies = [r["body"] for r in run.scripts[run.default].requests if r["path"] == endpoint and records_in(r) > 0]
        assert bodies and all(match(want, body, memory) for body in bodies), f"{endpoint} bodies: {bodies}"
    if "first" in expect:
        first = next(r["path"] for r in run.scripts[run.default].requests if records_in(r) > 0)
        assert first == expect["first"], f"the first request with a record went to {first}"
    if expect.get("strictJson"):
        for request in requests:
            if request["raw"]:
                json.loads(request["raw"].encode("latin-1").decode("utf-8"), parse_constant=lambda name: (_ for _ in ()).throw(ValueError(name)))
    if "sideEffects" in expect:
        assert SideEffect.calls == expect["sideEffects"], f"app code ran {SideEffect.calls} times"


def host_functions(names: list[str]) -> None:
    """The host's HTTP client behind the SDK's patch: same answer, same failure."""
    for name in names:
        if name == "fetch":
            sock = FakeSocket()
            connection = http.client.HTTPSConnection("example.test")
            connection.sock = sock  # type: ignore[assignment]
            connection.request("GET", "/")
            assert connection.getresponse().status == 200
        elif name == "fetch(invalid)":
            import urllib.request

            try:
                urllib.request.urlopen("not a url")
            except ValueError:
                pass
            else:
                raise AssertionError("an invalid URL did not fail as it does without the SDK")


def pings_sent(client: tasalio.Client) -> None:
    """Waits for the sender to finish the heartbeat pings queued so far."""
    dispatcher = getattr(client, "_dispatcher", None)
    if dispatcher is None:
        return
    while dispatcher.pings:
        time.sleep(0.001)
    with dispatcher.send_lock:
        pass


class Ended:
    """What a fixture's own process left behind: its requests, read back from the file it wrote them to."""

    def __init__(self, case: dict[str, Any], requests: list[dict[str, Any]]) -> None:
        self.case = case
        self.default = "default"
        self.scripts = {"default": Script()}
        self.scripts["default"].requests = requests
        self.lines = Lines()
        self.host_requests: list[dict[str, Any]] = []
        self.ordered = False


def execute_apart(case: dict[str, Any]) -> None:
    """A fixture that ends its process, by a signal or an uncaught error, runs in one of its own."""
    with tempfile.TemporaryDirectory() as folder:
        sink = os.path.join(folder, "requests.jsonl")
        open(sink, "w").close()
        done = subprocess.run([sys.executable, __file__, json.dumps(case), sink], capture_output=True, text=True, timeout=60, check=False)
        with open(sink, encoding="utf-8") as lines:
            requests = [json.loads(line) for line in lines]
    check(Ended(case, requests))  # type: ignore[arg-type]
    want = (case.get("expect") or {}).get("exitCode")
    if want is not None:
        code = 128 - done.returncode if done.returncode < 0 else done.returncode
        if os.name == "nt":
            # Windows has no 128 + n: the process ends as one without the SDK does on the same signal.
            raised = f"import signal; signal.raise_signal(signal.{case['steps'][-1]['args'][0]})"
            want = subprocess.run([sys.executable, "-c", raised], timeout=60, check=False).returncode
        assert code == want, f"exited with {code}, wanted {want}: {done.stderr[-2000:]}"


def end_process(case: dict[str, Any], sink: str) -> None:
    import signal

    run = Run(case, sink=sink)
    *steps, ending = case["steps"]
    asyncio.run(run.steps(steps))
    if ending["do"] == "crash":
        raise Exception(ending["args"][0])
    signal.raise_signal(getattr(signal, ending["args"][0]))
    time.sleep(30)


async def execute(case: dict[str, Any], heartbeats: bool = False) -> None:
    SideEffect.calls = 0
    run = Run(case, heartbeats)
    try:
        await run.steps(case.get("steps") or [])
        host_functions(case.get("host") or [])
        for client in run.clients.values():
            await asyncio.to_thread(pings_sent, client)
        check(run)
    finally:
        for client in run.clients.values():
            client.close(100)
        run.restore()


if __name__ == "__main__":
    end_process(json.loads(sys.argv[1]), sys.argv[2])
