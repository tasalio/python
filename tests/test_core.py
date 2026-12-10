from __future__ import annotations

import asyncio
import http.server
import json
import os
import subprocess
import sys
import textwrap
import threading
import time
import urllib.request
from collections.abc import Iterator
from typing import Any

import pytest
from helpers import Recorder, attrs, client

import tasalio
from tasalio._transport import HttpTransport


@pytest.fixture
def local_server() -> Iterator[tuple[str, list[dict[str, str]]]]:
    seen: list[dict[str, str]] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            seen.append({**{k.lower(): v for k, v in self.headers.items()}, "port": str(self.client_address[1])})
            self.send_response(503 if self.path == "/down" else 200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}", seen
    server.shutdown()


def run_python(code: str, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, timeout=30,
                          env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path), **env})


def test_outgoing_requests_are_traced_and_carry_identity_only_to_targets(local_server: Any) -> None:
    requests = pytest.importorskip("requests")
    httpx = pytest.importorskip("httpx")
    base, seen = local_server
    recorder = Recorder()
    c = client(recorder, disabled_integrations=["logging", "excepthook", "threading", "asyncio", "atexit"], trace_propagation_targets=["127.0.0.1"])
    unit = c._begin({"baggage": "tasalio.device_id=d9"}, "GET", 2, method="GET")
    urllib.request.urlopen(base + "/a?secret=1").read()
    requests.get(base + "/b")
    httpx.get(base.replace("://", "://user:pass@") + "/orders/123456789/c?token=t")
    asyncio.run(_httpx_async(httpx, base + "/d"))
    requests.get(base + "/down")
    unit.finish()
    urllib.request.urlopen(base + "/outside").read()
    assert c.flush()
    assert all("tasalio.device_id=d9" in h["baggage"] and h["traceparent"].startswith("00-" + unit.span.trace_id) for h in seen[:5])
    assert "traceparent" not in seen[5]
    spans = [s for s in recorder.items("/v1/traces") if s["kind"] == 3]
    assert [attrs(s)["url.full"].split("/")[-1] for s in spans] == ["a", "b", "c", "d", "down"]
    assert attrs(spans[2])["url.full"] == base + "/orders/*/c"
    assert unit.scope.breadcrumbs[2]["data"]["url"] == base + "/orders/*/c"
    assert all(s["parentSpanId"] == unit.span.span_id for s in spans)
    assert spans[-1]["status"]["code"] == 2 and attrs(spans[0])["http.response.status_code"] == 200


async def _httpx_async(httpx: Any, url: str) -> None:
    async with httpx.AsyncClient() as http_client:
        await http_client.get(url)


def test_no_identity_leaves_for_hosts_that_are_not_targets(local_server: Any) -> None:
    base, seen = local_server
    c = client(Recorder())
    unit = c._begin({"baggage": "tasalio.device_id=d9"}, "GET", 2)
    urllib.request.urlopen(base + "/x").read()
    unit.finish()
    assert "baggage" not in seen[0] and "traceparent" not in seen[0]


def test_transport_adds_no_headers_of_its_own_and_keeps_the_connection(local_server: Any) -> None:
    base, seen = local_server
    transport = HttpTransport(base, None, lambda *a: None)
    for _ in range(3):
        assert transport("GET", base + "/v1/config", b"", {"Authorization": "Bearer k"}, 5)[0] == 200
    assert set(seen[0]) - {"host", "accept-encoding", "port"} == {"authorization"}
    assert len({h["port"] for h in seen}) == 1


def test_every_request_names_the_sdk_and_only_pings_go_without_the_bearer_key() -> None:
    recorder = Recorder()
    c = client(recorder)
    c.capture_exception(RuntimeError("boom"))
    c.track("signed_up")
    c.logger.info("hello")
    c.start_span("work", lambda: None)
    c.check_in("nightly", "ok")
    assert c.flush(2000)
    assert {"/v1/config", "/v1/errors", "/v1/batch", "/v1/logs", "/v1/traces", "/v1/check-ins/nightly"} <= set(recorder.paths())
    assert {r["headers"]["User-Agent"] for r in recorder.requests} == {f"tasalio-python/{tasalio.VERSION}"}
    assert {(r["path"], r["headers"].get("Authorization")) for r in recorder.requests} == {
        *((p, "Bearer tsl_sk_test") for p in ("/v1/config", "/v1/errors", "/v1/batch", "/v1/logs", "/v1/traces")), ("/v1/check-ins/nightly", None)}


def test_a_patch_that_fails_leaves_the_host_request_alone(local_server: Any, monkeypatch: Any) -> None:
    base, _ = local_server
    c = client(Recorder())
    monkeypatch.setattr(c, "_outgoing_start", lambda *a: (_ for _ in ()).throw(RuntimeError("broken")))
    unit = c._begin({}, "GET", 2)
    assert urllib.request.urlopen(base + "/x").read() == b"ok"
    unit.finish()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork on this platform")
def test_sender_restarts_in_a_forked_child() -> None:
    result = run_python("""
        import json, os, tasalio
        sent = []
        def transport(method, url, body, headers, timeout):
            sent.append(url)
            return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'
        c = tasalio.init(key="tsl_sk_x", host="https://h", transport=transport)
        c.track("parent")
        pid = os.fork()
        if pid == 0:
            c.track("child")
            os._exit(0 if c.flush() and any("/v1/batch" in u for u in sent) else 3)
        _, status = os.waitpid(pid, 0)
        print(json.dumps({"child": os.waitstatus_to_exitcode(status), "parent": c.flush()}))
    """)
    assert json.loads(result.stdout.strip().splitlines()[-1]) == {"child": 0, "parent": True}, result.stderr


def test_uncaught_errors_in_main_thread_threads_and_tasks() -> None:
    result = run_python("""
        import asyncio, gc, json, threading, tasalio
        bodies = []
        def transport(method, url, body, headers, timeout):
            import gzip
            if headers.get("Content-Encoding") == "gzip": body = gzip.decompress(body)
            if url.endswith("/v1/errors"):
                bodies.extend(json.loads(body)["errors"])
                print(json.dumps([f'{e["exceptions"][0]["value"]}:{e["mechanism"]["type"]}:{e["mechanism"]["handled"]}' for e in bodies]), flush=True)
            return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'
        tasalio.init(key="tsl_sk_x", host="https://h", transport=transport)
        t = threading.Thread(target=lambda: 1 / 0); t.start(); t.join()
        async def fail(): raise KeyError("task")
        async def main():
            asyncio.get_running_loop().create_task(fail())
            await asyncio.sleep(0.01)
            gc.collect()
        asyncio.run(main())
        gc.collect()
        raise ValueError("main")
    """)
    last = json.loads([line for line in result.stdout.splitlines() if line.startswith("[")][-1])
    assert last == ["division by zero:uncaught:False", "'task':uncaught:False", "main:uncaught:False"], result.stderr
    assert "ValueError: main" in result.stderr


def test_monitor_decorator_context_manager_and_async() -> None:
    recorder = Recorder()
    c = client(recorder)
    tasalio._client = c

    @tasalio.monitor("tok-a")
    def job(x: int) -> int:
        return x * 2

    @tasalio.monitor("tok-b")
    async def async_job() -> str:
        return "ok"

    assert job(4) == 8
    assert asyncio.run(async_job()) == "ok"
    with pytest.raises(SystemExit), tasalio.monitor("tok-c"):
        sys.exit(3)
    assert c.flush()
    urls = [r["url"].split("/v1/check-ins/")[1].split("?")[0] for r in recorder.requests if "check-ins" in r["url"]]
    assert urls == ["tok-a/start", "tok-a", "tok-b/start", "tok-b", "tok-c/start", "tok-c/3"]
    assert not any("Authorization" in r["headers"] for r in recorder.requests if "check-ins" in r["url"])


def test_serverless_flushes_before_returning() -> None:
    recorder = Recorder()
    tasalio._client = client(recorder, flush_interval_ms=600_000)

    @tasalio.serverless
    def handler(event: dict[str, Any], context: Any) -> str:
        tasalio.track("invoked")
        return "done"

    assert handler({}, None) == "done"
    assert recorder.items("/v1/batch")[0]["name"] == "invoked"


def test_public_key_sends_errors_and_events_but_not_logs_or_traces() -> None:
    recorder = Recorder()
    lines: list[str] = []
    logger = type("L", (), {"warning": lambda self, m: lines.append(m), "error": lambda self, m: lines.append(m), "debug": lambda self, m: None})()
    c = tasalio.Client(key="tsl_pk_public", host="https://h", transport=recorder, logger=logger, default_integrations=False)
    c.logger.info("x")
    c.start_span("s", lambda: None)
    c.track("e")
    assert c.flush()
    assert sorted(set(recorder.paths()) - {"/v1/config"}) == ["/v1/batch"]
    assert any("secret key" in line for line in lines)


def test_the_self_test_says_whether_tasalio_is_switched_off_or_has_no_key(capsys: Any, monkeypatch: Any) -> None:
    from tasalio.__main__ import run

    monkeypatch.delenv("TASALIO_KEY", raising=False)
    assert run(tasalio.Client(key="tsl_sk_test", enabled=False)) == 1
    assert run(tasalio.Client(enabled=False)) == 1
    assert run(tasalio.Client(logger=type("L", (), {"error": lambda self, m: None})())) == 1
    assert capsys.readouterr().out.splitlines() == [
        "nothing was sent: Tasalio is switched off (enabled is false)",
        "nothing was sent: Tasalio is switched off (enabled is false)",
        "nothing was sent: the key is missing, set TASALIO_KEY",
    ]


def test_the_self_test_answers_for_each_signal_that_is_on(capsys: Any) -> None:
    from tasalio.__main__ import run

    accepted = '202 {"received":1,"rejected":0,"errors":[]}'
    assert run(client(Recorder(), logs=False, error_sample_rate=0, event_sample_rate=0, traces_sample_rate=0)) == 0
    assert capsys.readouterr().out.splitlines() == [
        f"error    /v1/errors  {accepted}",
        f"event    /v1/batch   {accepted}",
        "log      off: the logs option is false",
        "span     /v1/traces  200 {}",
        "all accepted",
    ]

    assert run(tasalio.Client(key="tsl_pk_public", host="https://h", transport=Recorder(), default_integrations=False, traces=False,
                              logger=type("L", (), {"warning": lambda self, m: None})())) == 1
    assert capsys.readouterr().out.splitlines() == [
        f"error    /v1/errors  {accepted}",
        f"event    /v1/batch   {accepted}",
        "log      not sent: logs and spans need the secret key (tsl_sk_...)",
        "span     off: the traces option is false",
        "not everything was accepted; see the lines above",
    ]

    class TracesOffForTheProject(Recorder):
        def __call__(self, method: str, url: str, *rest: Any) -> tuple[int, dict[str, str], bytes]:
            answer = super().__call__(method, url, *rest)
            return (200, {}, b'{"services": {"traces": false}}') if url.endswith("/v1/config") else answer

    assert run(client(TracesOffForTheProject())) == 0
    assert capsys.readouterr().out.splitlines()[3:] == ["span     off: switched off in the project's settings", "all accepted"]

    refused = Recorder()
    assert run(client(lambda method, url, *rest: (400, {}, b"{}") if url.endswith("/v1/logs") else refused(method, url, *rest))) == 1
    assert capsys.readouterr().out.splitlines()[2:] == [
        "log      /v1/logs    400 {}", "span     /v1/traces  200 {}", "not everything was accepted; see the lines above",
    ]


def test_calls_before_init_are_quiet_no_ops(caplog: Any) -> None:
    tasalio._client = None
    tasalio._warned = False
    tasalio.track("x")
    tasalio.capture_message("y")
    assert tasalio.with_scope(lambda: 5) == 5
    assert [r.getMessage() for r in caplog.records].count("tasalio: called before tasalio.init(); nothing is sent") == 1


def test_with_scope_and_start_span_work_for_coroutines() -> None:
    recorder = Recorder()
    c = client(recorder)

    async def inner() -> int:
        c.set_tag("in", "scope")
        return await c.start_span("child", _one)

    async def _one() -> int:
        return 1

    assert asyncio.run(c.with_scope(inner)) == 1
    assert "in" not in c.get_current_scope().tags
    assert c.flush()
    assert [s["name"] for s in recorder.items("/v1/traces")] == ["child"]


def test_sync_capture_never_waits_on_the_network() -> None:
    def slow(*args: Any) -> Any:
        time.sleep(1)
        return 202, {}, b"{}"

    c = tasalio.Client(key="tsl_sk_x", host="https://h", transport=slow, flush_at=1, default_integrations=False)
    started = time.monotonic()
    for _ in range(50):
        c.track("fast")
        c.capture_message("fast")
    assert time.monotonic() - started < 0.5
    c.close(100)


def test_release_is_read_only_from_the_variables_the_spec_lists(tmp_path: Any) -> None:
    from tasalio._options import parse

    def release(environ: dict[str, str]) -> str | None:
        return parse({}, environ)[0].release

    names = [
        "TASALIO_RELEASE", "VERCEL_GIT_COMMIT_SHA", "CF_PAGES_COMMIT_SHA", "RENDER_GIT_COMMIT", "RAILWAY_GIT_COMMIT_SHA",
        "HEROKU_SLUG_COMMIT", "HEROKU_BUILD_COMMIT", "SOURCE_VERSION", "GITHUB_SHA", "CI_MERGE_REQUEST_SOURCE_BRANCH_SHA",
        "CI_COMMIT_SHA", "BITBUCKET_COMMIT", "CIRCLE_SHA1", "BUILD_SOURCEVERSION", "CODEBUILD_RESOLVED_SOURCE_VERSION",
        "AWS_COMMIT_ID", "BUILDKITE_COMMIT", "DRONE_COMMIT_SHA", "SEMAPHORE_GIT_SHA", "CIRRUS_CHANGE_IN_REPO", "CM_COMMIT",
        "GIT_CLONE_COMMIT_HASH", "TRAVIS_PULL_REQUEST_SHA", "COMMIT_REF", "GIT_COMMIT", "BUILD_VCS_NUMBER",
    ]
    for i, name in enumerate(names):
        assert release({n: n.lower() for n in names[i:]}) == name.lower()
        assert release({name: name, **{n: "" for n in names[:i]}}) is None
    assert release({"FLY_IMAGE_REF": "registry.fly.io/app:deployment-01J", "K_REVISION": "api-00042-xyz"}) is None
    assert release({"TASALIO_RELEASE": "TASALIO_RELEASE", "GIT_COMMIT": "abc123"}) == "abc123"
    event = tmp_path / "event.json"
    event.write_text(json.dumps({"pull_request": {"head": {"sha": "head1"}}}))
    pull = {"GITHUB_EVENT_NAME": "pull_request", "GITHUB_EVENT_PATH": str(event), "GITHUB_SHA": "merge1"}
    assert release(pull) == "head1"
    assert release({**pull, "GITHUB_EVENT_NAME": "push"}) == "merge1"
    assert release({**pull, "SOURCE_VERSION": "source1"}) == "source1"


def test_invalid_id_warnings_never_run_app_code(caplog: Any) -> None:
    calls: list[str] = []

    class Account:
        def __repr__(self) -> str:
            calls.append("repr")
            return "<Account ann@example.com>"

        __str__ = __repr__

    c = client(Recorder())
    c.set_user(Account())
    c.identify(Account())
    c.track("e", None, {"user_id": Account()})
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len([w for w in warnings if w.endswith("[Account]")]) == 3, warnings
    assert calls == []


def test_every_surface_redacts_sensitive_keys() -> None:
    recorder = Recorder()
    c = client(recorder, redacted_keys=["plan"])
    c.identify("u1", {"api_token": "t1", "plan": "pro", "email": "a@example.com"}, {"session_id": "s1"})
    c.set_traits({"password": "p1"})
    c.set_tags({"auth_token": "t2", "plan": "pro", "region": "eu"})
    c.set_context("credentials", {"user": "x"})
    c.set_context({"plan": "pro"})
    c.add_breadcrumb({"message": "b", "data": {"secret": "s2"}})
    c.capture_message("m", {"tags": {"session": "s3", "build": "7"}, "context": {"plan": "pro"}})
    c.track("e", {"password": "p2", "plan": "pro"})
    c.start_span("s", lambda: None, {"auth_token": "t3", "plan": "pro", "session.id": "s9", "device.id": "d9"})
    c.logger.info("l", {"secret": "s4", "plan": "pro"})
    assert c.flush()
    identify, traits = recorder.items("/v1/batch", "identify")
    assert identify["$set"] == {"api_token": "[Filtered]", "plan": "[Filtered]", "$email": "a@example.com"}
    assert identify["$set_once"] == {"session_id": "[Filtered]"} and traits["$set"] == {"password": "[Filtered]"}
    [error] = recorder.items("/v1/errors")
    assert error["tags"] == {"auth_token": "[Filtered]", "plan": "[Filtered]", "region": "eu", "session": "[Filtered]", "build": "7"}
    assert error["context"]["credentials"] == "[Filtered]" and error["context"]["plan"] == "[Filtered]"
    assert error["breadcrumbs"][0]["data"] == {"secret": "[Filtered]"}
    assert recorder.items("/v1/batch")[0]["payload"] == {"password": "[Filtered]", "plan": "[Filtered]"}
    [span] = recorder.items("/v1/traces")
    assert attrs(span)["auth_token"] == "[Filtered]" and attrs(span)["plan"] == "[Filtered]"
    assert attrs(span)["session.id"] == "s9" and attrs(span)["device.id"] == "d9" and attrs(span)["user.id"] == "u1"
    [log] = recorder.items("/v1/logs")
    assert attrs(log)["secret"] == "[Filtered]" and attrs(log)["plan"] == "[Filtered]"
