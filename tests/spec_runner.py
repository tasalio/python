"""Runs the shared spec fixtures against the public API with a scripted in-process transport."""
from __future__ import annotations

import asyncio
import email.utils
import gzip
import http.client
import io
import json
import logging
import re
import threading
import time
import types
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import tasalio
from tasalio.asgi import TasalioMiddleware as AsgiMiddleware
from tasalio.wsgi import TasalioMiddleware as WsgiMiddleware

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = json.loads((ROOT / "tasalio-spec.json").read_text(encoding="utf-8"))
FIXTURES = ROOT / "spec" / "fixtures"
NO_METHOD = object()


def load(name: str) -> list[dict[str, Any]]:
    data = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    return list(data.get("scenarios") or data.get("cases") or [])


class Script:
    """The scripted ingest: plays `respond` in order, records every request."""

    def __init__(self, respond: list[dict[str, Any]] | None = None, config: Any = None, config_status: int | None = None,
                 hang: bool = False, throws: bool = False) -> None:
        self.respond = list(respond or [])
        self.config = config
        self.config_status = config_status
        self.hang = hang
        self.throws = throws
        self.requests: list[dict[str, Any]] = []
        self.lock = threading.Lock()

    def __call__(self, method: str, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> tuple[int, dict[str, str], bytes]:
        if self.throws:
            raise RuntimeError("transport throws")
        if self.hang:
            time.sleep(timeout)
            raise TimeoutError("unreachable")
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
            self.requests.append({"path": path, "query": dict(urllib.parse.parse_qsl(parts.query)), "headers": dict(headers), "body": parsed})
            index = next((i for i, r in enumerate(self.respond) if not r.get("endpoint") or r["endpoint"] == path), None)
            response = self.respond.pop(index) if index is not None else None
        if response is None:
            if path.startswith("/v1/check-ins/"):
                return 200, {}, b'{"ok":true}'
            if path in ("/v1/logs", "/v1/traces"):
                return 200, {}, b"{}"
            items = (parsed or {}).get("batch") or (parsed or {}).get("errors") or [] if isinstance(parsed, dict) else []
            return 202, {}, json.dumps({"received": len(items), "rejected": 0, "errors": []}).encode()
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
    if kind == "null":
        return None
    if kind == "integer":
        return 42
    if kind == "object":
        return {}
    if kind == "list_of_null":
        return [None]
    raise ValueError(kind)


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
        found = re.fullmatch(r"(error|hostile|props|bigint)\((.*)\)", value)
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
ID_KEYS = {"userId": "user_id", "deviceId": "device_id", "sessionId": "session_id"}


def ids(value: Any) -> Any:
    return {ID_KEYS.get(k, k): v for k, v in value.items()} if isinstance(value, dict) else value


class Run:
    def __init__(self, case: dict[str, Any]) -> None:
        self.case = case
        self.lines = Lines()
        self.host_requests: list[dict[str, Any]] = []
        self.clients: dict[str, tasalio.Client] = {}
        self.scripts: dict[str, Script] = {}
        self.closing: dict[str, Any] = {}
        raw = render(case.get("options", {}))
        names = case.get("clients") or ["default"]
        for i, name in enumerate(names):
            script = Script(case.get("respond") if i == 0 else None, case.get("config"), case.get("configStatus"))
            self.scripts[name] = script
            self.clients[name] = self._client(raw, script, f"tsl_sk_{name}")
        self.default = names[0]

    def _client(self, raw: Any, script: Script, key: str) -> tasalio.Client:
        logger = logging.getLogger(f"tasalio-test-{id(self)}")
        logger.propagate = False
        logger.handlers = [self.lines]
        logger.setLevel(logging.DEBUG)
        if raw is None:
            return tasalio.Client(None)
        options: dict[str, Any] = {
            "key": key, "host": "https://ingest.test", "transport": script, "logger": logger,
            "disabled_integrations": ["logging", "excepthook", "threading", "asyncio", "atexit"],
        }
        for name, value in raw.items():
            if name == "hooks":
                options.update(hooks(value))
            elif name == "$runtime":
                script.hang = value == "unreachableHost"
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
        client = tasalio.Client(options)
        if "config" in self.case or "configStatus" in self.case:
            client._config_loaded.wait(3)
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
        if step.get("capability") == "js":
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
            result = method(*positional, fn)
            return await result if asyncio.iscoroutine(result) else result
        if do == "scope":
            scope = client.get_current_scope()
            for nested in step["steps"]:
                getattr(scope, snake(nested["do"]), lambda *a: None)(*render(nested.get("args") or []))
            return None
        if do in ("request", "requestThatThrows"):
            return await self.request(client, step, args)
        if do == "hostFetch":
            self.host_fetch(args[0])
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
        if do in ("track", "identify") and len(args) > 2:
            args[-1] = ids(args[-1])
        if do in ("captureException", "captureMessage") and len(args) > 1:
            args[1] = ids(args[1])
        method = getattr(client, snake(do), None)
        if method is None:
            return NO_METHOD
        return await asyncio.to_thread(method, *args) if do in ("flush", "close") else method(*args)

    async def request(self, client: tasalio.Client, step: dict[str, Any], args: list[Any]) -> Any:
        spec = args[0] if args and isinstance(args[0], dict) else {"method": "GET", "route": "/", "path": "/"}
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

    def host_fetch(self, url: str) -> None:
        parts = urllib.parse.urlsplit(url)
        connection = http.client.HTTPSConnection(parts.hostname or "", parts.port or 443)
        sock = FakeSocket()
        connection.sock = sock  # type: ignore[assignment]
        connection.request("GET", parts.path or "/")
        connection.getresponse().read()
        head = sock.sent.split(b"\r\n\r\n")[0].decode().split("\r\n")[1:]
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


def hooks(kind: str) -> dict[str, Any]:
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
        if path.startswith("/v1/check-ins/"):
            token, _, signal = path[len("/v1/check-ins/"):].partition("/")
            out.append({"endpoint": "check-in", "kind": "checkIn", "item": {
                "token": token, "signal": signal, "rid": request["query"].get("rid"), "body": body if isinstance(body, str) else ""}})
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
        return isinstance(actual, dict) and all(match(v, actual.get(k), memory) for k, v in expected.items())
    if isinstance(expected, list):
        return isinstance(actual, list) and len(actual) >= len(expected) and all(match(e, a, memory) for e, a in zip(expected, actual, strict=False))
    return bool(expected == actual)


def check(run: Run) -> None:
    expect = run.case.get("expect") or {}
    memory: dict[str, Any] = {}
    sent = {name: wire(script) for name, script in run.scripts.items()}

    def candidates(entry: dict[str, Any]) -> list[dict[str, Any]]:
        records = sent[entry.get("client") or run.default]
        if "checkIn" in entry:
            return [r["item"] for r in records if r["kind"] == "checkIn" and match(entry["checkIn"], r["item"], memory)]
        kind = "identify" if "identify" in entry else "item"
        want = entry.get(kind, {})
        return [r["item"] for r in records if r["endpoint"] == entry.get("endpoint") and r["kind"] == kind and match(want, r["item"], memory)]

    for entry in expect.get("sent") or []:
        found = None
        for item in candidates(entry):
            if any(item.get(f) is None or item.get(f) != memory.get(label) for f, label in (entry.get("same") or {}).items()):
                continue
            if any(not item.get(f) or item.get(f) == memory.get(label) for f, label in (entry.get("differs") or {}).items()):
                continue
            limit = entry.get("maxTopLevelKeys")
            if limit and len(set().union(*(set(item.get(f) or {}) for f in limit["of"]))) > limit["max"]:
                continue
            found = item
            break
        assert found is not None, f"not sent: {json.dumps(entry)}\nsent: {json.dumps(sent, default=str)[:3000]}"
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
            assert totals.get((want["reason"], want["category"])) == want["quantity"], f"report {want}, got {totals}"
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


async def execute(case: dict[str, Any]) -> None:
    run = Run(case)
    try:
        await run.steps(case.get("steps") or [])
        host_functions(case.get("host") or [])
        for client in run.clients.values():
            await asyncio.to_thread(pings_sent, client)
        check(run)
    finally:
        for client in run.clients.values():
            client.close(100)
