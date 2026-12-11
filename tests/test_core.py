from __future__ import annotations

import asyncio
import gzip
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


def test_headers_the_app_set_are_kept_and_baggage_is_merged_once(local_server: Any) -> None:
    requests = pytest.importorskip("requests")
    httpx = pytest.importorskip("httpx")
    base, seen = local_server
    c = client(Recorder(), trace_propagation_targets=["127.0.0.1"])
    unit = c._begin({"baggage": "tasalio.device_id=d9"}, "GET", 2)
    own = {"traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01", "Baggage": "vendor=1,tasalio.device_id=old"}
    requests.get(base + "/a", headers=own)
    httpx.get(base + "/b", headers=own)
    unit.finish()
    for headers in seen:
        assert headers["traceparent"] == own["traceparent"]
        assert headers["baggage"] == "vendor=1,tasalio.device_id=d9"


def test_an_https_url_through_urllib3_is_named_https() -> None:
    urllib3 = pytest.importorskip("urllib3")
    from spec_runner import FakeSocket

    recorder = Recorder()
    c = client(recorder)
    unit = c._begin({}, "GET", 2)
    class Socket(FakeSocket):
        def settimeout(self, timeout: object) -> None:
            pass

    connection = urllib3.connection.HTTPSConnection("api.internal")
    connection.sock = Socket()
    connection.request("GET", "/x")
    connection.getresponse().read()
    unit.finish()
    assert c.flush()
    assert [attrs(s)["url.full"] for s in recorder.items("/v1/traces") if s["kind"] == 3] == ["https://api.internal/x"]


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
    token = "0123456789abcdef0123456789abcdef"
    c.check_in("nightly", "ok")
    c.check_in(token, "ok")
    assert c.flush(2000)
    keyed = ("/v1/config", "/v1/errors", "/v1/batch", "/v1/logs", "/v1/traces", "/v1/check-ins")
    assert {*keyed, f"/v1/check-ins/{token}"} <= set(recorder.paths())
    assert {r["headers"]["User-Agent"] for r in recorder.requests} == {f"tasalio-python/{tasalio.VERSION}"}
    assert {(r["path"], r["headers"].get("Authorization")) for r in recorder.requests} == {
        *((p, "Bearer tsl_sk_test") for p in keyed), (f"/v1/check-ins/{token}", None)}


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

    @tasalio.monitor("job-a", schedule="0 3 * * *", grace=10)
    def job(x: int) -> int:
        return x * 2

    @tasalio.monitor("job-b")
    async def async_job() -> str:
        return "ok"

    assert job(4) == 8
    assert asyncio.run(async_job()) == "ok"
    with pytest.raises(SystemExit), tasalio.monitor("job-c"):
        sys.exit(3)
    with pytest.raises(SystemExit), tasalio.monitor("job-d"):
        sys.exit(256)
    assert c.flush()
    sent = [r["body"] for r in recorder.requests if r["path"] == "/v1/check-ins"]
    assert [(b["handle"], b["status"], b.get("exitCode")) for b in sent] == [
        ("job-a", "start", None), ("job-a", "ok", None), ("job-b", "start", None), ("job-b", "ok", None),
        ("job-c", "start", None), ("job-c", "fail", 3), ("job-d", "start", None), ("job-d", "fail", None)]
    assert [b.get("monitor") for b in sent[:3]] == [{"schedule": "0 3 * * *", "grace": 10}, None, None]
    assert sent[0]["runId"] == sent[1]["runId"] != sent[2]["runId"] and sent[1]["durationMs"] >= 0
    assert {b["environment"] for b in sent} == {"production"}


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


def html(*args: Any) -> tuple[int, dict[str, str], bytes]:
    return 200, {"Content-Type": "text/html; charset=utf-8"}, b"<html>Sign in to the hotel Wi-Fi</html>"


def test_html_is_never_ingests_answer() -> None:
    c = tasalio.Client(key="tsl_sk_test", host="https://ingest.test", transport=html, default_integrations=False)
    c.track("kept")
    assert not c.flush() and not c.flush()
    d = c._dispatcher
    [entry] = d.queues[next(s for s in d.queues if s.path == "/v1/batch")]
    assert entry.attempts == 0 and not d.stopped and d.strikes == {}
    # The hold is the clock plus the wait, so on a coarse clock it can come out a float's rounding above the wait.
    assert 290 < d.until["event"] - time.monotonic() <= 300 + 1e-9
    c.close(100)


def test_the_queue_is_capped_by_bytes_spans_first_then_logs_then_events_and_an_error_last() -> None:
    recorder = Recorder()
    c = client(recorder, max_queue_bytes=60_000, flush_at=1_000_000, flush_interval_ms=3_600_000)
    c.capture_message("kept to the end")
    c.start_span("first to go", lambda: None)
    c.logger.info("second to go")
    for i in range(40):
        c.track("event", {"n": i, **{f"pad{k}": "x" * 200 for k in range(10)}})
    d = c._dispatcher
    sizes = {s.path: len(q) for s, q in d.queues.items()}
    assert sizes["/v1/errors"] == 1 and sizes["/v1/traces"] == 0 and sizes["/v1/logs"] == 0 and 0 < sizes["/v1/batch"] < 40
    assert d.bytes <= 60_000 and d.bytes == sum(len(e.json) for q in d.queues.values() for e in q)
    assert {k: v for k, v in d.reports.items() if k[0] == "queue_overflow"} == {
        ("queue_overflow", "span"): 1, ("queue_overflow", "log"): 1, ("queue_overflow", "event"): 40 - sizes["/v1/batch"]}
    c.logger.info("x" * 5000)
    assert len(d.queues[next(s for s in d.queues if s.path == "/v1/logs")]) == 0, "a log that finds no log or span to evict is itself dropped"
    assert c.flush()
    assert [e["name"] for e in recorder.items("/v1/batch")] == ["event"] * sizes["/v1/batch"]


def test_the_batch_halves_after_a_timeout_or_a_reset_and_returns_after_an_acceptance() -> None:
    sizes: list[int] = []
    failures: list[Exception] = [ConnectionRefusedError("refused"), OSError("no route"), TimeoutError("slow link"), ConnectionResetError("reset")]

    def transport(method: str, url: str, body: bytes, headers: Any, timeout: float) -> tuple[int, dict[str, str], bytes]:
        if "/v1/batch" not in url:
            return 200, {}, b"{}"
        sizes.append(len(json.loads(gzip.decompress(body) if headers.get("Content-Encoding") else body)["batch"]))
        if failures:
            raise failures.pop(0)
        return 202, {}, b"{}"

    c = tasalio.Client(key="tsl_sk_test", host="https://ingest.test", transport=transport, default_integrations=False,
                       max_batch_size=40, flush_at=1_000_000, flush_interval_ms=3_600_000)
    for _ in range(100):
        c.track("e")
    assert not any([c.flush(50), c.flush(50), c.flush(50), c.flush(50)])
    assert c.flush(500)
    assert sizes == [40, 40, 40, 20, 10, 40, 40, 10]
    c.close(100)


@pytest.mark.parametrize("status", [408, 503])
def test_a_408_or_a_bare_503_waits_ten_seconds_which_only_an_explicit_flush_lifts(status: int) -> None:
    answers = [(status, {}), (503, {"Retry-After": "30"})]
    sent: list[float] = []

    def transport(method: str, url: str, body: bytes, headers: Any, timeout: float) -> tuple[int, dict[str, str], bytes]:
        if "/v1/batch" not in url:
            return 200, {}, b"{}"
        sent.append(time.monotonic())
        found, extra = answers.pop(0) if answers else (202, {})
        return found, extra, b"{}"

    c = tasalio.Client(key="tsl_sk_test", host="https://ingest.test", transport=transport, default_integrations=False,
                       flush_at=1_000_000, flush_interval_ms=3_600_000)
    c.track("e")
    assert not c.flush(100)
    d = c._dispatcher
    # The hold is the clock plus the wait, so on a coarse clock it can come out a float's rounding above the wait.
    assert 9 < d.until["event"] - time.monotonic() <= 10 + 1e-9
    c._send_due()
    assert len(sent) == 1, "the sender waits out the floor"
    assert not c.flush(100) and len(sent) == 2, "an explicit flush tries again at once"
    assert not c.flush(100) and len(sent) == 2, "a wait the server set holds through a flush"
    c.close(100)


def test_requests_say_when_they_were_built_and_what_the_sdk_cost() -> None:
    recorder = Recorder()
    c = client(recorder)
    c.track("a")
    c.capture_message("b")
    assert c.flush()
    bodies = {r["path"]: r["body"] for r in recorder.requests if r["path"] in ("/v1/batch", "/v1/errors")}
    assert all(abs(time.time() - time.mktime(time.strptime(b["sent_at"][:19], "%Y-%m-%dT%H:%M:%S")) + time.timezone) < 5 for b in bodies.values())
    overhead = bodies["/v1/errors"]["client_report"]["overhead"]
    assert overhead["queue_high_water"] == 2 and overhead.keys() <= {"init_ms", "queue_high_water", "requests", "bytes_raw", "bytes_sent"}
    assert "client_report" not in bodies["/v1/batch"], "overhead is reported once a minute, not with every request"


def test_one_error_shape_is_sent_at_most_max_errors_per_minute() -> None:
    recorder = Recorder()
    c = client(recorder, max_errors_per_minute=3)

    def fail(i: int) -> None:
        try:
            raise ValueError("storm")
        except ValueError as error:
            c._recent.clear()
            c.capture_exception(error, {"user_id": f"u{i}"})

    for i in range(10):
        fail(i)
    c.capture_message("another shape")
    assert c.flush()
    assert [e["exceptions"][0]["value"] for e in recorder.items("/v1/errors")] == ["storm"] * 3 + ["another shape"]
    assert c._dispatcher.reports == {} and len(c._shapes) == 2
    for i in range(60):
        c.capture_message(f"shape {i}")
    assert len(c._shapes) == 50


def test_a_bot_gets_no_trace_and_what_it_breaks_is_still_captured() -> None:
    recorder = Recorder()
    c = client(recorder)
    for n, agent in enumerate(("Mozilla/5.0 (compatible; Googlebot/2.1)", "tasalio-uptime/1.0", "Mozilla/5.0 Firefox/130")):
        unit = c._begin_request({"user-agent": agent, "traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"}, "GET", "https", "app.test", "/")
        c.capture_message(f"broke for visitor {n}")
        unit.finish()
    assert c.flush()
    assert len(recorder.items("/v1/traces")) == 1 and len(recorder.items("/v1/errors")) == 3


def test_an_exception_that_was_never_thrown_gets_the_capture_sites_stack() -> None:
    recorder = Recorder()
    c = client(recorder)
    c.capture_exception(ValueError("made, not raised"))
    assert c.flush()
    [error] = recorder.items("/v1/errors")
    assert error["mechanism"]["synthetic"] is True
    assert error["exceptions"][0]["stack"][-1]["function"] == "test_an_exception_that_was_never_thrown_gets_the_capture_sites_stack"


def test_source_context_is_bounded_and_redacted(tmp_path: Any) -> None:
    def raised(source: str, path: Any) -> Exception:
        path.write_text(source)
        try:
            exec(compile("\n\nraise ValueError('x')", str(path), "exec"), {"__name__": "app"})
        except ValueError as error:
            return error
        raise AssertionError

    recorder = Recorder()
    c = client(recorder)
    c.capture_exception(raised("a = 1\nAPI_KEY = 'sk_test_abcdefghij12'\nraise ValueError('x')  # " + "y" * 400 + "\nb = 2\n", tmp_path / "small.py"))
    c.capture_exception(raised("#" * 2_100_000 + "\n\nraise ValueError('x')\n", tmp_path / "large.py"))
    # A named pipe would block the read for good; a folder is the other path that is no regular file, and Windows has it too.
    special = tmp_path / "special.py"
    os.mkfifo(special) if hasattr(os, "mkfifo") else special.mkdir()
    c.capture_exception(raised_from(str(special)))
    assert c.flush()
    small, large, pipe = (e["exceptions"][0]["stack"][-1] for e in recorder.items("/v1/errors"))
    assert small["pre_context"] == ["a = 1", "API_KEY = '[Filtered]'"] and small["post_context"] == ["b = 2"]
    assert len(small["context_line"]) == 256 and small["context_line"].startswith("raise ValueError('x')")
    assert "context_line" not in large and "context_line" not in pipe
    off = client(recorder, source_context_lines=0)
    off.capture_exception(raised("a = 1\nb = 2\nraise ValueError('x')\n", tmp_path / "off.py"))
    assert off.flush()
    assert "context_line" not in recorder.items("/v1/errors")[-1]["exceptions"][0]["stack"][-1]


def raised_from(path: str) -> Exception:
    try:
        exec(compile("\n\nraise ValueError('y')", path, "exec"), {"__name__": "app"})
    except ValueError as error:
        return error
    raise AssertionError


def test_the_host_name_is_sent_only_as_server_name() -> None:
    recorder = Recorder()
    c = client(recorder, server_name="web-1")
    c.track("a")
    c.logger.info("b")
    assert c.flush()
    resource = attrs(next(r for r in recorder.requests if r["path"] == "/v1/logs")["body"]["resourceLogs"][0]["resource"])
    assert resource["host.name"] == "web-1" and resource["process.pid"] == os.getpid()
    assert next(r for r in recorder.requests if r["path"] == "/v1/batch")["body"]["context"]["$server_name"] == "web-1"
    plain = Recorder()
    c = client(plain)
    c.logger.info("b")
    assert c.flush()
    assert "host.name" not in attrs(plain.requests[-1]["body"]["resourceLogs"][0]["resource"])


def test_a_timestamp_from_the_caller_is_sent_as_given() -> None:
    import datetime

    recorder = Recorder()
    c = client(recorder)
    c.track("a", {}, {"timestamp": "2026-12-01T10:00:00+01:00"})
    c.track("b", {}, {"timestamp": datetime.datetime(2026, 12, 1, 9, 0, 0, 123456, tzinfo=datetime.timezone.utc), "event_id": "not a uuid"})
    c.capture_message("c", {"timestamp": "2026-12-01T09:00:00.5Z"})
    assert c.flush()
    assert [e["timestamp"] for e in recorder.items("/v1/batch")] == ["2026-12-01T09:00:00.000Z", "2026-12-01T09:00:00.123Z"]
    assert recorder.items("/v1/errors")[0]["timestamp"] == "2026-12-01T09:00:00.500Z"
    assert len(recorder.items("/v1/batch")[1]["event_id"]) == 36


def test_heartbeats_takes_all_from_code_or_the_environment_and_all_is_off_in_development() -> None:
    from tasalio._options import parse

    assert [parse({}, {"TASALIO_HEARTBEATS": v})[0].heartbeats for v in ("all", "ALL", "1", "0")] == ["all", "all", True, False]
    options, _, problems = parse({"heartbeats": "every"})
    assert options.heartbeats is None and problems
    on = {"key": "tsl_sk_test", "host": "https://ingest.test", "default_integrations": False, "transport": Recorder()}
    assert tasalio.Client(heartbeats="all", **on)._heartbeats
    assert not tasalio.Client(heartbeats="all", environment="development", **on)._heartbeats
    assert tasalio.Client(heartbeats=True, environment="development", **on)._heartbeats


def test_start_heartbeat_is_one_per_handle_and_a_run_left_open_fails_at_close() -> None:
    recorder = Recorder()
    c = client(recorder)
    beat = c.start_heartbeat("worker", {"interval_ms": 1})
    assert c.start_heartbeat("worker") is beat and beat.interval == 30
    beat.stop()
    assert c.start_heartbeat("worker") is not beat
    unfinished = tasalio.monitor("nightly")
    tasalio._client = c
    unfinished.__enter__()
    assert c.close()
    sent = [(r["body"]["handle"], r["body"]["status"]) for r in recorder.requests if r["path"] == "/v1/check-ins"]
    assert sent == [("worker", "ok"), ("worker", "ok"), ("nightly", "start"), ("nightly", "fail")]
    assert c._beat() == float("inf") and tasalio.start_heartbeat("after close").interval == 60


def test_a_heartbeat_run_is_a_unit_of_work() -> None:
    recorder = Recorder()
    c = client(recorder)
    c.set_tag("outer", "1")

    def job() -> None:
        c.set_tag("inner", "1")
        c.track("ran")

    c.with_heartbeat("nightly", job)
    c.capture_message("after")
    assert c.flush()
    assert recorder.items("/v1/errors")[0]["tags"] == {"outer": "1"}
    start = next(r["body"] for r in recorder.requests if r["path"] == "/v1/check-ins")
    assert len(start["traceId"]) == 32 and start["runId"].count("-") == 4


def test_the_apps_own_signal_handler_is_left_alone_and_handle_signals_turns_it_off() -> None:
    result = run_python("""
        import signal, tasalio
        own = lambda number, frame: None
        signal.signal(signal.SIGTERM, own)
        tasalio.init(key="tsl_sk_x", host="http://127.0.0.1:9", flush_interval_ms=3600000)
        assert signal.getsignal(signal.SIGTERM) is own
        assert signal.getsignal(signal.SIGINT) is signal.default_int_handler
        print("ok")
    """)
    assert result.stdout.strip() == "ok", result.stderr
    result = run_python("""
        import signal, tasalio
        tasalio.init(key="tsl_sk_x", host="http://127.0.0.1:9", flush_interval_ms=3600000, handle_signals=False)
        assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL
        print("ok")
    """)
    assert result.stdout.strip() == "ok", result.stderr


def test_redacted_keys_take_patterns_and_secret_environment_values_are_redacted(monkeypatch: Any) -> None:
    import re

    monkeypatch.setenv("BILLING_API_KEY", "no-shape-at-all-1")
    monkeypatch.setenv("WORKER_TOKEN_TTL", "86400000000000")
    recorder = Recorder()
    c = client(recorder, redacted_keys=["plan code", re.compile("nationalid", re.I)], redact_values=["Tr0ub4dor&3-corp"])
    c.track("a", {"planCode": "p1", "customerNationalIdNumber": "x1", "plan_codes": "kept", "note": "no-shape-at-all-1 Tr0ub4dor&3-corp 86400000000000"})
    assert c.flush()
    assert recorder.items("/v1/batch")[0]["payload"] == {
        "planCode": "[Filtered]", "customerNationalIdNumber": "[Filtered]", "plan_codes": "kept", "note": "[Filtered] [Filtered] 86400000000000"}


def test_the_logging_hook_follows_log_level_and_names_the_logger_as_the_scope() -> None:
    import logging

    recorder = Recorder()
    c = client(recorder, log_level="debug", disabled_integrations=["excepthook", "threading", "asyncio", "atexit"])
    log = logging.getLogger("app.billing")
    log.setLevel(logging.DEBUG)
    logging.addLevelName(25, "NOTICE")
    try:
        log.debug("d")
        log.log(25, "n")
        log.critical("c")
        c.logger.warn("w")
    finally:
        log.setLevel(logging.NOTSET)
    assert c.flush()
    scopes = next(r for r in recorder.requests if r["path"] == "/v1/logs")["body"]["resourceLogs"][0]["scopeLogs"]
    found = {s["scope"]["name"]: [(r["body"]["stringValue"], r["severityText"], r["severityNumber"]) for r in s["logRecords"]] for s in scopes}
    assert found == {"app.billing": [("d", "debug", 5), ("n", "notice", 10), ("c", "critical", 18)], "tasalio-python": [("w", "warn", 13)]}
    c.close()


def test_a_dead_ingest_costs_one_job_the_wait_and_not_every_job() -> None:
    tried: list[str] = []

    def down(method: str, url: str, *rest: Any) -> Any:
        if url.endswith("/v1/batch"):
            tried.append(url)
        raise TimeoutError("no answer")

    c = tasalio.Client(key="tsl_sk_test", host="https://ingest.test", transport=down, default_integrations=False,
                       flush_interval_ms=3_600_000, shutdown_timeout_ms=200)
    for _ in range(3):
        c.track("job done")
        c._flush_job()
    assert len(tried) == 1, "the hold a failure leaves stands for the jobs that follow"
    assert not c.flush(50) and len(tried) == 2, "a flush the app asks for still tries"
    c.close(50)


def test_one_exception_reaches_every_client_once() -> None:
    first, second = Recorder(), Recorder()
    a, b = client(first), client(second)
    error = ValueError("shared")
    for c in (a, b, a):
        c.capture_exception(error)
    assert a.flush() and b.flush()
    assert len(first.items("/v1/errors")) == len(second.items("/v1/errors")) == 1



def test_a_sender_started_inside_a_request_carries_no_scope() -> None:
    c = client(Recorder(), disabled_integrations=["logging", "excepthook", "asyncio", "atexit"])
    unit = c._begin({}, "GET", 2)
    c._thread = None
    c._ensure_sender()
    unit.finish()
    assert c._thread is not None and "run" not in vars(c._thread)
    c.close()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot remove a working directory in use")
def test_tasalio_imports_and_reports_from_a_deleted_working_directory() -> None:
    result = run_python("""
        import os, tempfile
        gone = tempfile.mkdtemp()
        os.chdir(gone)
        os.rmdir(gone)
        from tasalio import _errors
        try:
            raise ValueError("x")
        except ValueError as error:
            print(_errors.exceptions(error)[0]["type"])
    """)
    assert result.returncode == 0 and result.stdout.strip() == "ValueError", result.stderr


def test_an_exceptiongroup_backport_group_is_followed() -> None:
    backport = pytest.importorskip("exceptiongroup")
    from tasalio import _errors

    group = backport.ExceptionGroup("several", [KeyError("inner")])
    assert [e["type"] for e in _errors.exceptions(group)] == ["ExceptionGroup", "KeyError"]


@pytest.mark.skipif(sys.version_info < (3, 12), reason="a task's context is readable from Python 3.12")
def test_an_asyncio_task_error_is_reported_in_the_task_s_scope() -> None:
    import gc

    recorder = Recorder()
    c = client(recorder, disabled_integrations=["logging", "excepthook", "threading", "atexit"])

    async def fail() -> None:
        raise ValueError("lost task")

    async def main() -> None:
        unit = c._begin({}, "GET", 2)
        c.set_user("u1")
        task = asyncio.ensure_future(fail())
        await asyncio.sleep(0)
        unit.finish()
        del task
        gc.collect()

    asyncio.run(main())
    assert c.flush()
    assert [(e["exceptions"][0]["value"], e.get("user_id")) for e in recorder.items("/v1/errors")] == [("lost task", "u1")]


def test_with_heartbeat_keeps_the_scope_and_trace_it_runs_in() -> None:
    recorder = Recorder()
    c = client(recorder, heartbeats=True)
    unit = c._begin({"traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"}, "GET", 2)
    c.set_user("u1")

    def job() -> None:
        raise ValueError("job failed")

    with pytest.raises(ValueError):
        c.with_heartbeat("nightly", job)
    unit.finish()
    assert c.flush()
    [error] = recorder.items("/v1/errors")
    assert (error["user_id"], error["trace_id"]) == ("u1", "a" * 32)
    assert {r["body"]["traceId"] for r in recorder.requests if r["path"] == "/v1/check-ins"} == {"a" * 32}
