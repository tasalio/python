from __future__ import annotations

import asyncio
import datetime
import io
import logging
import signal
import sys
import time
from collections.abc import Callable
from typing import Any

import pytest
from helpers import Recorder, attrs, client, use

import tasalio

django_recorder = Recorder()
django_client: list[tasalio.Client] = []


def depth() -> int:
    """How many frames deep the caller runs."""
    frame, count = sys._getframe(1), 0
    while frame is not None:
        frame, count = frame.f_back, count + 1
    return count


def wait_for(found: Callable[[], Any], seconds: float = 10.0) -> Any:
    until = time.monotonic() + seconds
    while not found() and time.monotonic() < until:
        time.sleep(0.01)
    return found()


class Body:
    """A request body that counts every read made of it."""

    def __init__(self, data: bytes) -> None:
        self.data = io.BytesIO(data)
        self.reads = 0

    def read(self, size: int = -1) -> bytes:
        self.reads += 1
        return self.data.read(size)

    def readline(self, size: int = -1) -> bytes:
        self.reads += 1
        return self.data.readline(size)

    def readinto(self, buffer: Any) -> int:
        self.reads += 1
        return self.data.readinto(buffer)


def django_setup() -> None:
    import django
    from django.conf import settings

    if settings.configured:
        use(django_client[0])
        return
    tasalio._client = None
    settings.configure(
        DEBUG=False, ALLOWED_HOSTS=["*"], ROOT_URLCONF=__name__, SECRET_KEY="test",
        INSTALLED_APPS=["django.contrib.contenttypes", "django.contrib.auth", "django.contrib.sessions", "tasalio.django"],
        MIDDLEWARE=["django.contrib.sessions.middleware.SessionMiddleware", "django.contrib.auth.middleware.AuthenticationMiddleware"],
        DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}},
        TASALIO={"key": "tsl_sk_test", "host": "https://ingest.test", "transport": django_recorder,
                 "disabled_integrations": ["logging", "excepthook", "threading", "asyncio", "atexit"]},
    )
    django.setup()
    django_client.append(tasalio._ensure())


def django_views() -> list[Any]:
    from django.contrib.auth import login
    from django.contrib.auth.models import User
    from django.core.exceptions import PermissionDenied
    from django.db import connection
    from django.http import Http404, HttpResponse
    from django.urls import path
    from django.views.decorators.debug import sensitive_post_parameters

    def user(request: Any, pk: int) -> HttpResponse:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1 WHERE 'secret' = 'secret'")
        tasalio.track("viewed user", {"id": pk})
        tasalio.logger.info("loaded user", {"id": pk})
        return HttpResponse("ok")

    def boom(request: Any) -> HttpResponse:
        raise ValueError("django boom")

    def missing(request: Any) -> HttpResponse:
        raise Http404("nope")

    def sign_in(request: Any) -> HttpResponse:
        from django.core.management import call_command

        call_command("migrate", verbosity=0)
        account, _ = User.objects.get_or_create(username="alice")
        login(request, account)
        tasalio.capture_message("after login")
        return HttpResponse("in")

    def one(request: Any) -> HttpResponse:
        User.objects.filter(username="nobody").exists()
        return HttpResponse("one")

    def whoami(request: Any) -> HttpResponse:
        return HttpResponse(str(request.user.pk))

    def stream(request: Any) -> Any:
        from django.http import StreamingHttpResponse

        return StreamingHttpResponse(iter(["a", "b"]))

    async def anote(request: Any) -> HttpResponse:
        tasalio.capture_message("async note")
        return HttpResponse("noted")

    async def awho(request: Any) -> HttpResponse:
        from asgiref.sync import sync_to_async

        pk = (await request.auser()).pk if hasattr(request, "auser") else await sync_to_async(lambda: request.user.pk)()
        return HttpResponse(str(pk))

    def denied(request: Any) -> HttpResponse:
        raise PermissionDenied

    def down(request: Any) -> HttpResponse:
        raise RuntimeError("django down")

    async def adenied(request: Any) -> HttpResponse:
        raise PermissionDenied

    async def adown(request: Any) -> HttpResponse:
        raise RuntimeError("django async down")

    def once(request: Any) -> HttpResponse:
        raise RuntimeError("django once")

    def echo(request: Any) -> HttpResponse:
        untouched = not request._read_started and "_post" not in vars(request)
        return HttpResponse(request.body if untouched else b"the body was read before the view ran")

    async def aecho(request: Any) -> HttpResponse:
        return echo(request)

    def deep(request: Any) -> HttpResponse:
        return HttpResponse(str(depth()))

    async def adeep(request: Any) -> HttpResponse:
        return HttpResponse(str(depth()))

    @sensitive_post_parameters("pin_code", "maiden_name")
    def pin(request: Any) -> HttpResponse:
        tasalio.set_tag("maiden_name", "Okafor")
        tasalio.add_breadcrumb({"message": "pin form", "data": {"maiden_name": "Okafor"}})
        tasalio.track("pin set", {"pin_code": "1234", "maiden_name": "Okafor", "plan": "pro", "form": {"maiden_name": "Okafor"},
                                  "mothersMaidenName": "Okafor", "maiden": "Okafor"})
        tasalio.logger.info("pin set", {"maiden_name": "Okafor"})
        with tasalio.start_span("check pin", attributes={"maiden_name": "Okafor"}):
            tasalio.capture_message("pin kept", {"context": {"maiden_name": "Okafor"}})
        return HttpResponse("ok")

    def plain(request: Any) -> HttpResponse:
        tasalio.track("plain form", {"maiden_name": "Okafor"})
        return HttpResponse("ok")

    @sensitive_post_parameters()
    def every(request: Any) -> HttpResponse:
        tasalio.track("form opened", {"nickname": "Dee"})
        parsed = "_post" in vars(request)
        tasalio.track("form sent", {"nickname": request.POST["nickname"], "plan": "pro"})
        return HttpResponse("the SDK parsed the form" if parsed else "ok")

    def seen(request: Any, pk: int) -> HttpResponse:
        tasalio.track("request seen", {"request": request})
        tasalio.capture_message("request kept", {"context": {"request": request}})
        return HttpResponse("ok" if "_post" not in vars(request) and not request._read_started else "the SDK read the request")

    return [path("users/<int:pk>/", user), path("boom/", boom), path("missing/", missing), path("login/", sign_in),
            path("one/", one), path("whoami/", whoami), path("stream/", stream), path("anote/", anote), path("awho/", awho),
            path("denied/", denied), path("down/", down), path("adenied/", adenied), path("adown/", adown), path("once/", once),
            path("echo/", echo), path("aecho/", aecho), path("deep/", deep), path("adeep/", adeep), path("pin/", pin), path("plain/", plain),
            path("every/", every), path("seen/<int:pk>/", seen)]


urlpatterns: list[Any] = []


def test_django() -> None:
    pytest.importorskip("django")
    django_setup()
    urlpatterns[:] = django_views()
    from django.conf import settings
    from django.test import Client

    assert settings.MIDDLEWARE[0] == "tasalio.django.TasalioMiddleware"
    web = Client(raise_request_exception=False)
    assert web.get("/users/7/", HTTP_BAGGAGE="tasalio.device_id=d1,tasalio.session_id=s1").status_code == 200
    assert web.get("/boom/", HTTP_USER_AGENT="ua", HTTP_X_API_KEY="k1", HTTP_CF_CONNECTING_IP="203.0.113.7").status_code == 500
    assert web.get("/missing/").status_code == 404
    assert web.get("/login/", HTTP_COOKIE="tsl_did=d2").status_code == 200
    assert tasalio.flush()
    r = django_recorder
    spans = {s["name"]: s for s in r.items("/v1/traces")}
    assert attrs(spans["GET /users/<int:pk>/"])["http.response.status_code"] == 200
    assert attrs(spans["GET /users/<int:pk>/"])["url.path"] == "/users/<int:pk>/"
    assert attrs(spans["GET /boom/"])["http.response.status_code"] == 500 and spans["GET /boom/"]["status"]["code"] == 2
    assert spans["GET /missing/"]["status"]["code"] == 0
    query = next(s for s in r.items("/v1/traces") if attrs(s).get("db.system.name") == "sqlite")
    assert attrs(query)["db.query.text"] == "SELECT ? WHERE ? = ?"
    assert query["parentSpanId"] == spans["GET /users/<int:pk>/"]["spanId"]
    event = next(e for e in r.items("/v1/batch") if e["name"] == "viewed user")
    assert event["device_id"] == "d1" and event["session_id"] == "s1" and event["context"]["$route"] == "/users/<int:pk>/"
    errors = r.items("/v1/errors")
    boom = next(e for e in errors if e["exceptions"][0]["value"] == "django boom")
    assert boom["mechanism"] == {"type": "framework", "handled": False, "synthetic": False}
    assert boom["request"]["url"].endswith("/boom/") and boom["exceptions"][0]["stack"][-1]["in_app"]
    assert boom["request"]["headers"]["user-agent"] == "ua" and not {"x-api-key", "cf-connecting-ip", "cookie"} & set(boom["request"]["headers"])
    assert not [e for e in errors if e["exceptions"][0]["value"] == "nope"]
    login = next(e for e in errors if e["exceptions"][0]["value"] == "after login")
    assert login["user_id"] == "1" and login["device_id"] == "d2"
    assert {"user_id": "1", "device_id": "d2"}.items() <= next(i for i in r.items("/v1/batch", "identify") if i.get("device_id") == "d2").items()
    log = r.items("/v1/logs")[0]
    assert log["traceId"] == spans["GET /users/<int:pk>/"]["traceId"]


def test_django_loads_no_user_the_view_did_not() -> None:
    pytest.importorskip("django")
    django_setup()
    urlpatterns[:] = django_views()
    from django.contrib.auth.models import User
    from django.core.management import call_command
    from django.db import connection
    from django.test import Client
    from django.test.utils import CaptureQueriesContext

    call_command("migrate", verbosity=0)
    web = Client()
    web.force_login(User.objects.get_or_create(username="bob")[0])
    with CaptureQueriesContext(connection) as queries:
        assert web.get("/one/").status_code == 200
    assert len(queries) == 1, [q["sql"] for q in queries]
    assert web.get("/whoami/").status_code == 200
    response = web.get("/stream/")
    assert b"".join(response.streaming_content) == b"ab"
    response.close()
    assert tasalio.flush()
    spans = {s["name"]: s for s in django_recorder.items("/v1/traces") if s["kind"] == 2}
    bob = str(User.objects.get(username="bob").pk)
    assert "user.id" not in attrs(spans["GET /one/"]) and attrs(spans["GET /whoami/"])["user.id"] == bob
    assert attrs(spans["GET /stream/"])["http.response.status_code"] == 200


def test_flask() -> None:
    flask = pytest.importorskip("flask")
    from tasalio.flask import Tasalio

    recorder = Recorder()
    c = client(recorder)
    app = flask.Flask(__name__)
    Tasalio(app, client=c)

    @app.route("/items/<int:item>")
    def item(item: int) -> str:
        c.track("item viewed")
        return "ok"

    @app.route("/boom")
    def boom() -> str:
        raise RuntimeError("flask boom")

    web = app.test_client()
    with web.get("/items/3", headers={"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}) as response:
        assert response.status_code == 200
    with web.get("/boom", headers={"User-Agent": "ua", "X-Api-Key": "k1", "Content-Type": "text/plain"}) as response:
        assert response.status_code == 500
    with web.get("/nothing/48213?token=t") as response:
        assert response.status_code == 404
    assert c.flush()
    spans = {s["name"]: s for s in recorder.items("/v1/traces")}
    assert attrs(spans["GET /items/<int:item>"])["url.path"] == "/items/<int:item>"
    assert attrs(spans["GET"])["url.path"] == "/nothing/*"
    assert spans["GET /items/<int:item>"]["traceId"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert spans["GET /items/<int:item>"]["parentSpanId"] == "00f067aa0ba902b7"
    assert spans["GET /boom"]["status"]["code"] == 2
    [error] = recorder.items("/v1/errors")
    assert error["exceptions"][0]["value"] == "flask boom" and error["mechanism"]["handled"] is False
    assert error["context"]["$route"] == "/boom"
    assert error["request"]["headers"] == {"user-agent": "ua", "content-type": "text/plain", "host": "localhost"}


@pytest.mark.parametrize("kind", ["fastapi", "starlette"])
def test_asgi_frameworks(kind: str) -> None:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI, HTTPException
    from starlette.applications import Starlette
    from starlette.middleware import Middleware
    from starlette.responses import PlainTextResponse
    from starlette.routing import Route
    from starlette.testclient import TestClient

    from tasalio.fastapi import TasalioMiddleware

    recorder = Recorder()
    c = client(recorder)
    use(c)

    async def item(request: Any) -> PlainTextResponse:
        c.logger.info("item")
        return PlainTextResponse("ok")

    async def boom(request: Any) -> PlainTextResponse:
        raise RuntimeError(f"{kind} boom")

    async def gone(request: Any) -> PlainTextResponse:
        raise HTTPException(404)

    app: Any
    if kind == "fastapi":
        app = FastAPI()
        app.add_middleware(TasalioMiddleware)

        @app.get("/items/{item_id}")
        async def fastapi_item(item_id: int) -> dict[str, int]:
            return {"ok": item_id}

        @app.get("/boom")
        async def fastapi_boom() -> None:
            await boom(None)

        @app.get("/gone")
        async def fastapi_gone() -> None:
            await gone(None)
    else:
        app = Starlette(routes=[Route("/items/{item_id}", item), Route("/boom", boom), Route("/gone", gone)], middleware=[Middleware(TasalioMiddleware)])
    web = TestClient(app, raise_server_exceptions=False)
    assert web.get("/items/5").status_code == 200
    assert web.get("/boom", headers={"X-Shopify-Access-Token": "shpat_1", "Referer": "https://a.test/u/dana@example.com?q=1"}).status_code == 500
    assert web.get("/gone").status_code == 404
    assert c.flush()
    spans = {s["name"]: s for s in recorder.items("/v1/traces")}
    assert set(spans) >= {"GET /items/{item_id}", "GET /boom", "GET /gone"}, spans.keys()
    assert spans["GET /boom"]["status"]["code"] == 2 and spans["GET /gone"]["status"]["code"] == 0
    assert attrs(spans["GET /items/{item_id}"])["url.path"] == "/items/{item_id}"
    [error] = recorder.items("/v1/errors")
    assert error["exceptions"][0]["value"] == f"{kind} boom"
    assert error["request"]["headers"]["referer"] == "https://a.test/u/*" and "x-shopify-access-token" not in error["request"]["headers"]


def test_celery() -> None:
    celery = pytest.importorskip("celery")
    import tasalio.celery

    recorder = Recorder()
    c = client(recorder)
    app = celery.Celery("t", broker="memory://", backend="cache+memory://")
    app.conf.task_always_eager = True
    tasalio.celery.setup(c)

    @app.task(name="jobs.ok")
    def ok() -> str:
        c.track("job ran")
        return "done"

    @app.task(name="jobs.fail")
    def fail() -> None:
        raise ValueError("job failed")

    assert ok.apply(headers={"tasalio_heartbeat": "job-ok"}).get() == "done"
    fail.apply(headers={"tasalio_heartbeat": "job-fail"})
    assert c.flush()
    spans = {s["name"]: s for s in recorder.items("/v1/traces")}
    assert spans["jobs.ok"]["kind"] == 5 and attrs(spans["jobs.ok"])["messaging.system"] == "celery"
    assert spans["jobs.fail"]["status"]["code"] == 2
    [error] = recorder.items("/v1/errors")
    assert error["mechanism"]["type"] == "job" and error["context"]["celery"]["task"] == "jobs.fail"
    pings = [r["body"] for r in recorder.requests if r["path"] == "/v1/check-ins"]
    assert [(p["handle"], p["status"]) for p in pings] == [("job-ok", "start"), ("job-ok", "ok"), ("job-fail", "start"), ("job-fail", "fail")]
    assert pings[0]["runId"] == pings[1]["runId"] and pings[3]["output"] == "ValueError: job failed"


def test_logging_handler_turns_exceptions_into_errors() -> None:
    recorder = Recorder()
    c = client(recorder)
    log = logging.getLogger("app.payments")
    log.setLevel(logging.INFO)
    handler = tasalio.LoggingHandler(client=c)
    log.addHandler(handler)
    try:
        log.info("charging %s", "card", extra={"order": 7, "password": "x"})
        try:
            raise KeyError("declined")
        except KeyError:
            log.exception("charge failed")
        log.warning("plain warning")
    finally:
        log.removeHandler(handler)
    assert c.flush()
    logs = recorder.items("/v1/logs")
    assert [(r["body"]["stringValue"], r["severityText"]) for r in logs] == [
        ("charging card", "info"), ("charge failed", "error"), ("plain warning", "warning")]
    assert attrs(logs[0])["order"] == 7 and attrs(logs[0])["password"] == "[Filtered]"
    assert attrs(logs[1])["exception.type"] == "KeyError"
    [error] = recorder.items("/v1/errors")
    assert error["mechanism"]["type"] == "logger" and error["exceptions"][0]["type"] == "KeyError"
    assert error["breadcrumbs"][0]["message"] == "charging card"


def test_a_request_on_a_log_record_goes_as_its_type_name() -> None:
    class WSGIRequest:
        def __repr__(self) -> str:
            return "<WSGIRequest: POST '/password/reset/?token=s3cr3t'>"

    recorder = Recorder()
    c = client(recorder)
    log = logging.getLogger("django.request")
    handler = tasalio.LoggingHandler(client=c)
    log.addHandler(handler)
    try:
        log.warning("Bad Request: %s", "/password/reset/", extra={"status_code": 400, "request": WSGIRequest()})
    finally:
        log.removeHandler(handler)
    assert c.flush()
    [record] = recorder.items("/v1/logs")
    assert attrs(record)["request"] == "[WSGIRequest]" and attrs(record)["status_code"] == 400


def test_loguru_sink() -> None:
    loguru = pytest.importorskip("loguru")
    import tasalio.loguru

    recorder = Recorder()
    use(client(recorder))
    handler = loguru.logger.add(tasalio.loguru.sink)
    try:
        loguru.logger.bind(order=3).info("paid")
        try:
            raise ZeroDivisionError("division by zero")
        except ZeroDivisionError:
            loguru.logger.exception("failed")
    finally:
        loguru.logger.remove(handler)
    assert tasalio.flush()
    logs = recorder.items("/v1/logs")
    assert [(r["body"]["stringValue"], r["severityText"]) for r in logs] == [("paid", "info"), ("failed", "error")]
    assert attrs(logs[0])["order"] == 3
    [error] = recorder.items("/v1/errors")
    assert error["mechanism"]["type"] == "logger" and error["exceptions"][0]["type"] == "ZeroDivisionError"


def django_web(asynchronous: bool = False, **options: Any) -> Callable[..., Any]:
    """A logged-in test client's get, or its post when data is given: the sync client, or the async one run to its answer."""
    pytest.importorskip("django")
    django_setup()
    urlpatterns[:] = django_views()
    from asgiref.sync import async_to_sync
    from django.contrib.auth.models import User
    from django.core.management import call_command
    from django.test import AsyncClient, Client

    call_command("migrate", verbosity=0)
    web: Any = (AsyncClient if asynchronous else Client)(**options)
    web.force_login(User.objects.get_or_create(username="bob")[0])

    async def run(path: str, data: bytes | dict[str, str] | None, extra: dict[str, Any]) -> Any:
        return await (web.get(path, **extra) if data is None else web.post(path, data, **extra))

    def request(path: str, data: bytes | dict[str, str] | None = None, **extra: Any) -> Any:
        if asynchronous:
            return async_to_sync(run)(path, data, extra)
        return web.get(path, **extra) if data is None else web.post(path, data, **extra)

    return request


def django_spans() -> dict[str, Any]:
    assert tasalio.flush()
    return {s["name"]: s for s in django_recorder.items("/v1/traces") if s["kind"] == 2}


def django_errors(value: str) -> list[Any]:
    return [e for e in django_recorder.items("/v1/errors") if e["exceptions"][0]["value"] == value]


def test_django_async_view_never_forces_the_user(monkeypatch: pytest.MonkeyPatch) -> None:
    get = django_web(asynchronous=True)
    from django.contrib import auth
    from django.contrib.auth.models import User
    from django.db import connection
    from django.test.utils import CaptureQueriesContext

    forced: list[Any] = []
    load = auth.get_user
    monkeypatch.setattr(auth, "get_user", lambda request: forced.append(request) or load(request))
    with CaptureQueriesContext(connection) as queries:
        assert get("/anote/").content == b"noted"
    assert not forced and len(queries) == 0, [q["sql"] for q in queries]
    bob = str(User.objects.get(username="bob").pk)
    assert get("/awho/").content == bob.encode()
    spans = django_spans()
    assert "user.id" not in attrs(spans["GET /anote/"]) and attrs(spans["GET /awho/"])["user.id"] == bob
    [note] = django_errors("async note")
    assert "user_id" not in note


@pytest.mark.parametrize("asynchronous", [False, True])
def test_django_reports_the_final_status(asynchronous: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    from django.http import HttpResponse

    get = django_web(asynchronous, raise_request_exception=False)
    monkeypatch.setattr(sys.modules[__name__], "handler500", lambda request: HttpResponse("down", status=503), raising=False)
    prefix, message = ("a", "django async down") if asynchronous else ("", "django down")
    assert get(f"/{prefix}denied/").status_code == 403
    assert get(f"/{prefix}down/").status_code == 503
    spans = django_spans()
    denied, down = spans[f"GET /{prefix}denied/"], spans[f"GET /{prefix}down/"]
    assert attrs(denied)["http.response.status_code"] == 403 and denied["status"]["code"] == 0
    assert attrs(down)["http.response.status_code"] == 503 and down["status"] == {"code": 2, "message": "HTTP 503"}
    assert len(django_errors(message)) == 1


def test_django_captures_a_thrown_object_once() -> None:
    get = django_web(raise_request_exception=False)
    log = logging.getLogger("django.request")
    handler = tasalio.LoggingHandler(client=django_client[0])
    log.addHandler(handler)
    try:
        assert get("/once/").status_code == 500
    finally:
        log.removeHandler(handler)
    assert tasalio.flush()
    [error] = django_errors("django once")
    assert error["mechanism"]["type"] == "framework"
    assert [r for r in django_recorder.items("/v1/logs") if r["body"]["stringValue"].startswith("Internal Server Error: /once/")]


@pytest.mark.parametrize("asynchronous", [False, True])
def test_django_never_reads_the_body(asynchronous: bool) -> None:
    post = django_web(asynchronous)
    payload = b"pin_code=1234&" + b"x" * 70_000
    response = post("/aecho/" if asynchronous else "/echo/", payload, content_type="application/octet-stream")
    assert response.status_code == 200 and response.content == payload


@pytest.mark.parametrize("asynchronous", [False, True])
def test_django_wraps_once(asynchronous: bool) -> None:
    get = django_web(asynchronous)
    from django.conf import settings
    from django.db import connection

    import tasalio.django

    tasalio.django.setup()
    assert settings.MIDDLEWARE.count("tasalio.django.TasalioMiddleware") == 1
    assert connection.execute_wrappers.count(tasalio.django._query) == 1
    path = "/adeep/" if asynchronous else "/deep/"
    depths = [int(get(path).content) for _ in range(2000)]
    assert depths[0] == depths[-1] == max(depths)


def test_django_sensitive_post_parameters_are_redacted_keys_for_that_request() -> None:
    post = django_web()
    assert post("/pin/", {"pin_code": "1234", "maiden_name": "Okafor"}).content == b"ok"
    assert post("/plain/", {"maiden_name": "Okafor"}).content == b"ok"
    assert post("/every/", {"nickname": "Dee"}).content == b"ok"
    spans = django_spans()
    r = django_recorder
    events = {e["name"]: e["payload"] for e in r.items("/v1/batch") if "payload" in e}
    assert events["pin set"] == {"pin_code": "[Filtered]", "maiden_name": "[Filtered]", "plan": "pro", "form": {"maiden_name": "[Filtered]"},
                                 "mothersMaidenName": "[Filtered]", "maiden": "Okafor"}
    assert events["plain form"] == {"maiden_name": "Okafor"}
    assert events["form opened"] == {"nickname": "Dee"} and events["form sent"] == {"nickname": "[Filtered]", "plan": "pro"}
    [error] = django_errors("pin kept")
    assert error["tags"]["maiden_name"] == error["context"]["maiden_name"] == error["breadcrumbs"][0]["data"]["maiden_name"] == "[Filtered]"
    log = next(record for record in r.items("/v1/logs") if record["body"]["stringValue"] == "pin set")
    assert attrs(log)["maiden_name"] == "[Filtered]"
    check = next(s for s in r.items("/v1/traces") if s["name"] == "check pin")
    assert attrs(check)["maiden_name"] == "[Filtered]" and check["parentSpanId"] == spans["POST /pin/"]["spanId"]
    assert "maiden name" not in [" ".join(run) for run in django_client[0]._scrub.runs]


def test_django_request_is_sent_as_its_method_and_route(monkeypatch: pytest.MonkeyPatch) -> None:
    get = django_web()
    from django.contrib import auth

    forced: list[Any] = []
    load = auth.get_user
    monkeypatch.setattr(auth, "get_user", lambda request: forced.append(request) or load(request))
    assert get("/seen/7/?token=s3cr3t").content == b"ok"
    assert tasalio.flush() and not forced
    event = next(e for e in django_recorder.items("/v1/batch") if e["name"] == "request seen")
    assert event["payload"] == {"request": "GET /seen/<int:pk>/"}
    [error] = django_errors("request kept")
    assert error["context"]["request"] == "GET /seen/<int:pk>/"


def flask_app(**options: Any) -> tuple[Any, Any, Recorder, tasalio.Client]:
    flask = pytest.importorskip("flask")
    from tasalio.flask import Tasalio

    recorder = Recorder()
    c = client(recorder, **options)
    app = flask.Flask(__name__)
    Tasalio(app, client=c)

    @app.route("/deep")
    def deep() -> str:
        return str(depth())

    return flask, app, recorder, c


def test_flask_reports_the_final_status() -> None:
    _, app, recorder, c = flask_app()

    @app.errorhandler(KeyError)
    def missing(error: Exception) -> tuple[str, int]:
        return "missing", 422

    @app.errorhandler(500)
    def down(error: Exception) -> tuple[str, int]:
        return "down", 503

    @app.route("/missing")
    def lookup() -> str:
        raise KeyError("k")

    @app.route("/down")
    def fail() -> str:
        raise RuntimeError("flask down")

    web = app.test_client()
    with web.get("/missing") as missed, web.get("/down") as failed:
        assert (missed.status_code, failed.status_code) == (422, 503)
    assert c.flush()
    spans = {s["name"]: s for s in recorder.items("/v1/traces")}
    assert attrs(spans["GET /missing"])["http.response.status_code"] == 422 and spans["GET /missing"]["status"]["code"] == 0
    assert attrs(spans["GET /down"])["http.response.status_code"] == 503 and spans["GET /down"]["status"]["code"] == 2
    assert [e["exceptions"][0]["value"] for e in recorder.items("/v1/errors")] == ["flask down"]


def test_flask_captures_a_thrown_object_once() -> None:
    _, app, recorder, c = flask_app()

    @app.route("/boom/<name>")
    def boom(name: str) -> str:
        raise RuntimeError(f"flask {name}")

    handler = tasalio.LoggingHandler(client=c)
    app.logger.addHandler(handler)
    web = app.test_client()
    with web.get("/boom/logged") as response:
        assert response.status_code == 500
    app.config["PROPAGATE_EXCEPTIONS"] = True
    with pytest.raises(RuntimeError):
        web.get("/boom/raised")
    assert c.flush()
    assert [e["exceptions"][0]["value"] for e in recorder.items("/v1/errors")] == ["flask logged", "flask raised"]
    assert [r["severityText"] for r in recorder.items("/v1/logs")] == ["error"]
    assert [attrs(s)["http.response.status_code"] for s in recorder.items("/v1/traces")] == [500, 500]


def test_flask_never_reads_the_body() -> None:
    flask, app, _, _ = flask_app()
    payload = b"pin_code=1234&" + b"x" * 70_000
    body = Body(payload)
    reads: list[Any] = []

    @app.route("/echo", methods=["POST"])
    def echo() -> bytes:
        reads.append((body.reads, flask.request.environ["wsgi.input"] is body))
        return flask.request.get_data()  # type: ignore[no-any-return]

    with app.test_client().post("/echo", environ_overrides={"wsgi.input": body, "CONTENT_LENGTH": str(len(payload))}) as response:
        assert response.data == payload
    assert reads == [(0, True)]


def test_flask_wraps_once() -> None:
    from tasalio.flask import Tasalio
    from tasalio.wsgi import TasalioMiddleware

    _, app, recorder, c = flask_app()
    extension = Tasalio(app, client=c)
    extension.init_app(app)
    assert isinstance(app.wsgi_app, TasalioMiddleware) and not isinstance(app.wsgi_app.app, TasalioMiddleware)
    web = app.test_client()
    with web.get("/deep") as response:
        first = int(response.data)
    assert c.flush()
    assert [s["name"] for s in recorder.items("/v1/traces")] == ["GET /deep"]
    for _ in range(1999):
        with web.get("/deep") as response:
            last = int(response.data)
    assert first == last


def test_flask_request_is_sent_as_its_method_and_route() -> None:
    flask, app, recorder, c = flask_app()

    @app.route("/items/<int:item>")
    def item(item: int) -> str:
        c.track("request seen", {"request": flask.request._get_current_object()})
        return "ok"

    with app.test_client().get("/items/3?token=s3cr3t") as response:
        assert response.status_code == 200
    assert c.flush()
    assert [e["payload"] for e in recorder.items("/v1/batch")] == [{"request": "GET /items/<int:item>"}]


def wsgi_request(app: Any, body: Any = None) -> tuple[list[str], bytes]:
    """One request straight into a WSGI app: every status it started a response with, and the body."""
    from wsgiref.util import setup_testing_defaults

    environ: dict[str, Any] = {"PATH_INFO": "/work"}
    setup_testing_defaults(environ)
    if body is not None:
        environ.update({"REQUEST_METHOD": "POST", "wsgi.input": body})
    statuses: list[str] = []

    def start_response(status: str, headers: list[tuple[str, str]], exc_info: Any = None) -> Any:
        statuses.append(status)

    result = app(environ, start_response)
    try:
        return statuses, b"".join(result)
    finally:
        if hasattr(result, "close"):
            result.close()


def test_wsgi_reports_the_final_status() -> None:
    from tasalio.wsgi import TasalioMiddleware

    recorder = Recorder()
    c = client(recorder)

    def app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        try:
            raise OSError("upstream")
        except OSError:
            start_response("503 Service Unavailable", [], sys.exc_info())
        return [b"down"]

    assert wsgi_request(TasalioMiddleware(app, c)) == (["200 OK", "503 Service Unavailable"], b"down")
    assert c.flush()
    [span] = recorder.items("/v1/traces")
    assert attrs(span)["http.response.status_code"] == 503 and span["status"]["code"] == 2


def test_wsgi_wraps_once_and_captures_once() -> None:
    from tasalio.wsgi import TasalioMiddleware

    recorder = Recorder()
    c = client(recorder)

    def app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        if environ["REQUEST_METHOD"] == "POST":
            raise RuntimeError("wsgi boom")
        start_response("200 OK", [])
        return [str(depth()).encode()]

    wrapped = TasalioMiddleware(TasalioMiddleware(app, c), c)
    with pytest.raises(RuntimeError):
        wsgi_request(wrapped, io.BytesIO())
    first = int(wsgi_request(wrapped)[1])
    assert c.flush()
    assert [s["name"] for s in recorder.items("/v1/traces")] == ["POST", "GET"]
    assert [e["exceptions"][0]["value"] for e in recorder.items("/v1/errors")] == ["wsgi boom"]
    for _ in range(1999):
        last = int(wsgi_request(wrapped)[1])
    assert first == last


def test_wsgi_never_reads_the_body() -> None:
    from tasalio.wsgi import TasalioMiddleware

    payload = b"pin_code=1234&" + b"x" * 70_000
    body = Body(payload)
    reads: list[Any] = []

    def app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        reads.append((body.reads, environ["wsgi.input"] is body))
        start_response("200 OK", [])
        return [environ["wsgi.input"].read()]

    assert wsgi_request(TasalioMiddleware(app, client(Recorder())), body)[1] == payload
    assert reads == [(0, True)] and body.reads == 1


async def asgi_request(app: Any, method: str = "GET", path: str = "/", body: bytes = b"", receive: Any = None) -> tuple[int, bytes]:
    """One request straight into an ASGI app: the status it answered with, and the body."""
    sent: list[Any] = []
    waiting = [{"type": "http.request", "body": body, "more_body": False}]

    async def read() -> Any:
        return waiting.pop(0) if waiting else {"type": "http.disconnect"}

    async def send(message: Any) -> None:
        sent.append(message)

    scope = {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method, "scheme": "http", "path": path,
             "raw_path": path.encode(), "query_string": b"token=s3cr3t", "root_path": "", "headers": [(b"host", b"app.test")],
             "server": ("app.test", 80), "client": ("127.0.0.1", 50000)}
    await app(scope, receive or read, send)
    status = next(m["status"] for m in sent if m["type"] == "http.response.start")
    return status, b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")


ASGI_KINDS = ["starlette", "fastapi"]


def asgi_app(kind: str, routes: dict[str, Any], handlers: dict[Any, Any] | None = None, layers: int = 1) -> tuple[Any, Recorder, tasalio.Client]:
    """A Starlette or FastAPI app with the middleware added `layers` times, and the client it reports to."""
    pytest.importorskip("starlette")
    from starlette.applications import Starlette
    from starlette.middleware import Middleware
    from starlette.routing import Route

    from tasalio.fastapi import TasalioMiddleware

    make = pytest.importorskip("fastapi").FastAPI if kind == "fastapi" else Starlette
    recorder = Recorder()
    c = client(recorder)
    use(c)
    app = make(routes=[Route(path, endpoint, methods=["GET", "POST"]) for path, endpoint in routes.items()],
               middleware=[Middleware(TasalioMiddleware)] * layers, exception_handlers=handlers)
    return app, recorder, c


@pytest.mark.parametrize("kind", ASGI_KINDS)
def test_asgi_reports_the_final_status(kind: str) -> None:
    from starlette.responses import PlainTextResponse

    async def missing(request: Any) -> None:
        raise KeyError("k")

    async def down(request: Any) -> None:
        raise ValueError(f"{kind} down")

    async def unprocessable(request: Any, error: Exception) -> PlainTextResponse:
        return PlainTextResponse("missing", 422)

    async def unavailable(request: Any, error: Exception) -> PlainTextResponse:
        return PlainTextResponse("down", 503)

    app, recorder, c = asgi_app(kind, {"/missing": missing, "/down": down}, {KeyError: unprocessable, ValueError: unavailable})
    assert asyncio.run(asgi_request(app, path="/missing")) == (422, b"missing")
    assert asyncio.run(asgi_request(app, path="/down")) == (503, b"down")
    assert c.flush()
    spans = {s["name"]: s for s in recorder.items("/v1/traces")}
    assert attrs(spans["GET /missing"])["http.response.status_code"] == 422 and spans["GET /missing"]["status"]["code"] == 0
    assert attrs(spans["GET /down"])["http.response.status_code"] == 503 and spans["GET /down"]["status"]["code"] == 2
    assert [e["exceptions"][0]["value"] for e in recorder.items("/v1/errors")] == [f"{kind} down"]


@pytest.mark.parametrize("kind", ASGI_KINDS)
def test_asgi_wraps_once_and_captures_once(kind: str) -> None:
    from starlette.responses import PlainTextResponse

    async def boom(request: Any) -> None:
        raise RuntimeError(f"{kind} boom")

    async def deep(request: Any) -> PlainTextResponse:
        return PlainTextResponse(str(depth()))

    app, recorder, c = asgi_app(kind, {"/boom": boom, "/deep": deep}, layers=2)

    async def run() -> list[int]:
        with pytest.raises(RuntimeError):
            await asgi_request(app, path="/boom")
        return [int((await asgi_request(app, path="/deep"))[1]) for _ in range(2000)]

    depths = asyncio.run(run())
    assert depths[0] == depths[-1] == max(depths)
    assert c.flush()
    assert [s["name"] for s in recorder.items("/v1/traces")][:2] == ["GET /boom", "GET /deep"]
    assert [e["exceptions"][0]["value"] for e in recorder.items("/v1/errors")] == [f"{kind} boom"]


@pytest.mark.parametrize("kind", ASGI_KINDS)
def test_asgi_never_reads_the_body(kind: str) -> None:
    from starlette.responses import Response

    payload = b"pin_code=1234&" + b"x" * 70_000
    waiting = [{"type": "http.request", "body": payload[:1000], "more_body": True}, {"type": "http.request", "body": payload[1000:], "more_body": False}]
    reads: list[int] = []

    async def receive() -> Any:
        reads.append(len(waiting))
        return waiting.pop(0) if waiting else {"type": "http.disconnect"}

    async def echo(request: Any) -> Response:
        untouched = not reads
        return Response(await request.body() if untouched else b"the body was read before the handler ran")

    app, _, _ = asgi_app(kind, {"/echo": echo})
    assert asyncio.run(asgi_request(app, "POST", "/echo", receive=receive)) == (200, payload)
    assert reads[:2] == [2, 1]


def test_asgi_middleware_hands_the_app_its_own_receive() -> None:
    from tasalio.asgi import TasalioMiddleware

    given: list[Any] = []

    async def receive() -> Any:
        return {"type": "http.request", "body": b"whole", "more_body": False}

    async def app(scope: Any, receive: Any, send: Any) -> None:
        given.append(receive)
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": (await receive())["body"]})

    wrapped = TasalioMiddleware(TasalioMiddleware(app, client(Recorder())), client(Recorder()))
    assert asyncio.run(asgi_request(wrapped, "POST", receive=receive)) == (200, b"whole")
    assert given == [receive]


@pytest.mark.parametrize("kind", ASGI_KINDS)
def test_asgi_request_is_sent_as_its_method_and_route(kind: str) -> None:
    from starlette.responses import PlainTextResponse

    async def item(request: Any) -> PlainTextResponse:
        tasalio.track("request seen", {"request": request})
        # The template where the router leaves its match in the scope, else the path, reduced.
        return PlainTextResponse("GET /items/{item_id}" if "route" in request.scope else "GET /items/*")

    app, recorder, c = asgi_app(kind, {"/items/{item_id}": item})
    status, expected = asyncio.run(asgi_request(app, path="/items/48213"))
    assert status == 200 and c.flush()
    assert [e["payload"] for e in recorder.items("/v1/batch")] == [{"request": expected.decode()}]


def celery_worker(app: Any) -> Any:
    """A real worker for app, consuming in a thread of this process: tasks run as they do in production, not eagerly."""
    from celery.contrib.testing.worker import start_worker

    app.conf.broker_transport_options = {"polling_interval": 0.01}
    return start_worker(app, pool="solo", perform_ping_check=False)


@pytest.fixture
def quiet_celery() -> Any:
    """Keeps a worker from configuring logging for the whole test process."""
    signals = pytest.importorskip("celery.signals")

    def keep(**extra: Any) -> None:
        pass

    signals.setup_logging.connect(keep, weak=False)
    yield
    signals.setup_logging.disconnect(keep)


def test_celery_worker_flushes_after_each_task(quiet_celery: None) -> None:
    celery = pytest.importorskip("celery")
    import tasalio.celery

    waited: list[float] = []

    def down(method: str, url: str, body: bytes, headers: Any, timeout: float) -> tuple[int, dict[str, str], bytes]:
        if url.endswith("/v1/config"):
            return 200, {}, b"{}"
        waited.append(timeout)
        time.sleep(timeout)
        raise OSError("ingest is down")

    recorder = Recorder()
    c = client(recorder, flush_interval_ms=60_000)
    app = celery.Celery("flushing", broker="memory://", backend="cache+memory://")
    tasalio.celery.setup(c)

    @app.task(name="jobs.sent")
    def sent() -> str:
        tasalio.celery._get().track("job ran")
        return "done"

    assert sent.apply().get() == "done"
    time.sleep(0.2)
    assert not recorder.items("/v1/traces"), "a task run eagerly inside a request must not wait on the network"
    with celery_worker(app):
        assert sent.delay().get(timeout=10, interval=0.01) == "done"
        assert wait_for(lambda: len(recorder.items("/v1/traces")) == 2)
        assert [e["name"] for e in recorder.items("/v1/batch")] == ["job ran", "job ran"]
        # With ingest down the flush gives up at shutdown_timeout_ms, long before a request would time out, and the tasks go on.
        tasalio.celery.setup(client(down, flush_interval_ms=60_000, shutdown_timeout_ms=300))  # type: ignore[arg-type]
        assert sent.delay().get(timeout=10, interval=0.01) == "done"
        assert wait_for(lambda: waited)
        assert sent.delay().get(timeout=10, interval=0.01) == "done"
    # The time left is the deadline minus the clock, so on a coarse clock it can come out a float's rounding above 0.3.
    assert 0 < max(waited) <= 0.3 + 1e-9


def test_celery_captures_a_failure_once() -> None:
    celery = pytest.importorskip("celery")
    import tasalio.celery

    recorder = Recorder()
    c = client(recorder)
    app = celery.Celery("once", broker="memory://", backend="cache+memory://")
    app.conf.task_always_eager = True
    tasalio.celery.setup(c)
    tasalio.celery.setup(c)

    @app.task(name="jobs.once")
    def once() -> None:
        raise ValueError("celery once")

    log = logging.getLogger("celery.app.trace")
    handler = tasalio.LoggingHandler(client=c)
    log.addHandler(handler)
    try:
        once.apply()
    finally:
        log.removeHandler(handler)
    assert c.flush()
    assert [e["mechanism"]["type"] for e in recorder.items("/v1/errors")] == ["job"]
    assert [s["name"] for s in recorder.items("/v1/traces")] == ["jobs.once"]


def test_a_job_name_becomes_its_handle() -> None:
    from tasalio._schedule import cron, handle

    assert handle("Nightly Sync") == "nightly-sync"
    assert handle("jobs.reports:send  weekly_digest-2") == "jobs-reports-send-weekly_digest-2"
    assert handle("Übung ✓ täglich") == "-bung-t-glich"
    assert handle("N" * 80) == "n" * 64
    assert cron({0}, {3}, set(range(1, 32)), set(range(1, 13)), set(range(7))) == "0 3 * * *"
    assert cron(set(range(0, 60, 15)), set(range(9, 18)), {1, 15}, {1, 7}, {1, 2, 3, 4, 5}) == "*/15 9,10,11,12,13,14,15,16,17 1,15 1,7 1,2,3,4,5"
    assert cron({30}, set(range(0, 24, 2)), set(range(1, 32, 2)), set(range(1, 13)), {0, 6}) == "30 */2 */2 * 0,6"


def check_ins(recorder: Recorder) -> list[Any]:
    return [r["body"] for r in recorder.requests if r["path"] == "/v1/check-ins"]


def beat_run(heartbeats: bool | str) -> tuple[Recorder, dict[str, Any], dict[str, Any]]:
    """Every entry of a beat schedule published once, as beat does it: the recorder, and the start and finish of each handle."""
    celery = pytest.importorskip("celery")
    from celery import beat, signals
    from celery.schedules import crontab, schedule

    import tasalio.celery

    # Task names of their own: Celery shares every task made with @app.task among the apps of a process.
    sync_name, fail_name = f"beat.sync.{heartbeats}", f"beat.fail.{heartbeats}"
    recorder = Recorder()
    c = client(recorder, heartbeats=heartbeats)
    app = celery.Celery("beating", broker="memory://", backend="cache+memory://")
    app.conf.update(task_always_eager=True, timezone="Europe/Paris", beat_schedule={
        "Nightly sync": {"task": sync_name, "schedule": crontab(minute=0, hour=3), "options": {"headers": {"tasalio_heartbeat": "nightly"}}},
        "Billing retry": {"task": fail_name, "schedule": datetime.timedelta(minutes=5), "options": {"headers": {"tasalio_heartbeat": "billing"}}},
        "fast": {"task": sync_name, "schedule": 10.0, "options": {"headers": {"tasalio_heartbeat": "fast"}}},
        "by token": {"task": sync_name, "schedule": 3600, "options": {"headers": {"tasalio_heartbeat": TOKEN}}},
        "reports/weekdays": {"task": sync_name, "schedule": crontab(minute="*/15", hour="9-17", day_of_week="mon-fri")},
        "hourly": {"task": sync_name, "schedule": schedule(run_every=3600)},
        "every minute": {"task": sync_name, "schedule": 60},
        "tick": {"task": sync_name, "schedule": 10.0},
    })
    tasalio.celery.setup(c)

    @app.task(name=sync_name)
    def sync() -> str:
        return "ok"

    @app.task(name=fail_name)
    def fail() -> None:
        raise ValueError("card declined")

    service = beat.Service(app, scheduler_cls=beat.Scheduler)
    signals.beat_init.send(sender=service)
    signals.beat_init.send(sender=service)
    for name in app.conf.beat_schedule:
        service.scheduler.apply_async(service.scheduler.schedule[name], advance=False)
    assert c.flush()
    pings = check_ins(recorder)
    return recorder, {p["handle"]: p for p in pings if p["status"] == "start"}, {p["handle"]: p for p in pings if p["status"] != "start"}


TOKEN = "0123456789abcdef0123456789abcdef"
NAMED = {
    "nightly": {"name": "Nightly sync", "schedule": "0 3 * * *", "timezone": "Europe/Paris"},
    "billing": {"name": "Billing retry", "interval_seconds": 300},
}


def test_celery_beat_sends_the_schedule_of_each_entry_that_names_a_heartbeat(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="tasalio")
    recorder, starts, finishes = beat_run(heartbeats=True)
    assert {handle: p.get("monitor") for handle, p in starts.items()} == NAMED and set(finishes) == set(starts)
    assert all(finishes[handle]["runId"] == start["runId"] and finishes[handle]["durationMs"] >= 0 for handle, start in starts.items())
    assert all("monitor" not in p for p in finishes.values())
    assert (finishes["billing"]["status"], finishes["billing"]["output"], finishes["nightly"]["status"]) == ("fail", "ValueError: card declined", "ok")
    assert [r["path"] for r in recorder.requests if TOKEN in r["path"]] == [f"/v1/check-ins/{TOKEN}/start", f"/v1/check-ins/{TOKEN}"]
    warnings = [r.getMessage() for r in caplog.records if "more often than once a minute" in r.getMessage()]
    assert len(warnings) == 1 and "'fast'" in warnings[0]


def test_celery_beat_checks_in_every_entry_when_asked(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="tasalio")
    _, starts, finishes = beat_run(heartbeats="all")
    assert {handle: p.get("monitor") for handle, p in starts.items()} == {
        **NAMED,
        "reports-weekdays": {"name": "reports/weekdays", "schedule": "*/15 9,10,11,12,13,14,15,16,17 * * 1,2,3,4,5", "timezone": "Europe/Paris"},
        "hourly": {"name": "hourly", "interval_seconds": 3600},
        "every-minute": {"name": "every minute", "interval_seconds": 60},
    }
    assert set(finishes) == set(starts)
    warnings = [r.getMessage() for r in caplog.records if "more often than once a minute" in r.getMessage()]
    assert len(warnings) == 2 and "'tick'" in warnings[1]


def rq_job(name: str) -> str:
    tasalio.track("job ran", {"name": name})
    if name == "bad":
        raise ValueError("rq job failed")
    return name


def rq_work(queue: Any) -> None:
    """Runs every queued job in this process, the way a work horse runs one, and puts back the signal handlers RQ takes."""
    import rq

    kept = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}
    try:
        rq.SimpleWorker([queue], connection=queue.connection).work(burst=True)
    finally:
        for number, handler in kept.items():
            signal.signal(number, handler)


def test_rq() -> None:
    rq = pytest.importorskip("rq")
    fakeredis = pytest.importorskip("fakeredis")
    import tasalio.rq

    recorder = Recorder()
    c = client(recorder, flush_interval_ms=60_000)
    use(c)
    tasalio.rq.setup()
    tasalio.rq.setup()
    queue = rq.Queue("reports", connection=fakeredis.FakeStrictRedis())
    request = c._begin_request({"baggage": "tasalio.device_id=d1,tasalio.session_id=s1"}, "POST", "https", "app.test", "/reports")
    c.set_user("u1")
    good, bad = queue.enqueue(rq_job, "good"), queue.enqueue(rq_job, "bad", meta={"attempt": 1})
    request.finish()
    assert bad.meta["attempt"] == 1 and c.flush()
    sent = len(recorder.requests)
    rq_work(queue)
    assert len(recorder.requests) > sent, "nothing else sends what a work horse queued: it ends with os._exit"
    assert good.get_status(refresh=True) == "finished" and bad.get_status(refresh=True) == "failed"
    spans = {s["name"]: s for s in recorder.items("/v1/traces")}
    job, failed, parent = spans["test_frameworks.rq_job"], [s for s in recorder.items("/v1/traces") if s["kind"] == 5][1], spans["POST"]
    assert job["kind"] == 5 and attrs(job)["messaging.system"] == "rq" and attrs(job)["messaging.destination.name"] == "reports"
    assert failed["status"] == {"code": 2, "message": "rq job failed"}
    assert all(s["traceId"] == parent["traceId"] and s["parentSpanId"] == parent["spanId"] for s in (job, failed))
    assert attrs(failed)["user.id"] == "u1" and attrs(failed)["device.id"] == "d1" and attrs(failed)["session.id"] == "s1"
    events = [e for e in recorder.items("/v1/batch") if e.get("name") == "job ran"]
    assert [(e["payload"]["name"], e["user_id"], e["device_id"], e["session_id"]) for e in events] == [("good", "u1", "d1", "s1"), ("bad", "u1", "d1", "s1")]
    [error] = recorder.items("/v1/errors")
    assert error["exceptions"][0]["value"] == "rq job failed" and error["mechanism"] == {"type": "job", "handled": False, "synthetic": False}
    assert error["context"]["rq"] == {"job": "test_frameworks.rq_job", "id": bad.id} and error["trace_id"] == parent["traceId"]
    assert error["user_id"] == "u1" and error["device_id"] == "d1"


def test_rq_flush_never_raises_into_the_worker() -> None:
    rq = pytest.importorskip("rq")
    fakeredis = pytest.importorskip("fakeredis")
    import tasalio.rq

    def down(method: str, url: str, body: bytes, headers: Any, timeout: float) -> tuple[int, dict[str, str], bytes]:
        raise OSError("ingest is down")

    c = client(down, flush_interval_ms=60_000, shutdown_timeout_ms=300)  # type: ignore[arg-type]
    tasalio.rq.setup(c)
    queue = rq.Queue(connection=fakeredis.FakeStrictRedis())
    job = queue.enqueue(rq_job, "good")
    started = time.monotonic()
    rq_work(queue)
    assert job.get_status(refresh=True) == "finished" and time.monotonic() - started < 2


def aps_job(name: str) -> None:
    if name == "Nightly sync":
        time.sleep(0.05)
    aps_ran.append(name)
    if name == "Billing retry":
        raise ValueError("card declined")


aps_ran: list[str] = []


def aps_run(heartbeats: bool | str) -> tuple[Recorder, dict[str, Any], dict[str, Any]]:
    """One run of each job of a scheduler: the recorder, and the start and finish of each handle."""
    pytest.importorskip("apscheduler")
    from apscheduler.schedulers.background import BackgroundScheduler

    import tasalio.apscheduler

    recorder = Recorder()
    c = client(recorder, heartbeats=heartbeats)
    scheduler = BackgroundScheduler(timezone="Europe/Paris")
    tasalio.apscheduler.setup(scheduler, c)
    tasalio.apscheduler.setup(scheduler, c)
    nightly = tasalio.apscheduler.heartbeat("nightly")(lambda: aps_job("Nightly sync"))
    billing = tasalio.apscheduler.heartbeat("billing")(lambda: aps_job("Billing retry"))
    fast = tasalio.apscheduler.heartbeat("fast")(lambda: aps_job("fast"))
    now = datetime.datetime.now(datetime.timezone.utc)
    jobs = [
        (nightly, "Nightly sync", "cron", {"hour": 3, "minute": 0}),
        (billing, "Billing retry", "interval", {"minutes": 5}),
        (fast, "fast", "interval", {"seconds": 10}),
        (aps_job, "reports/weekdays", "cron", {"day_of_week": "mon-fri", "hour": "9-17", "minute": "*/15"}),
        (aps_job, "sundays", "cron", {"day_of_week": 6, "hour": 8}),
        (aps_job, "hourly", "interval", {"hours": 1}),
        (aps_job, "tick", "cron", {"second": "*/10"}),
        (aps_job, "month end", "cron", {"day": "last"}),
        (aps_job, "once", "date", {}),
    ]
    aps_ran.clear()
    for fn, name, trigger, fields in jobs:
        scheduler.add_job(fn, trigger, name=name, args=[] if fn is not aps_job else [name], next_run_time=now, misfire_grace_time=None, **fields)
    scheduler.start()
    try:
        assert wait_for(lambda: len(aps_ran) == len(jobs))
    finally:
        scheduler.shutdown(wait=True)
    assert c.flush()
    pings = check_ins(recorder)
    return recorder, {p["handle"]: p for p in pings if p["status"] == "start"}, {p["handle"]: p for p in pings if p["status"] != "start"}


APS_NAMED = {
    "nightly": {"name": "Nightly sync", "schedule": "0 3 * * *", "timezone": "Europe/Paris"},
    "billing": {"name": "Billing retry", "interval_seconds": 300},
}


def test_apscheduler_sends_the_schedule_of_each_job_that_names_a_heartbeat(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="tasalio")
    recorder, starts, finishes = aps_run(heartbeats=True)
    assert {handle: p.get("monitor") for handle, p in starts.items()} == APS_NAMED and set(finishes) == set(starts)
    assert all(finishes[handle]["runId"] == start["runId"] for handle, start in starts.items())
    assert finishes["nightly"]["durationMs"] >= 40
    order = [(p["handle"], p["status"]) for p in check_ins(recorder)]
    assert all(order.index((handle, "start")) < order.index((handle, finishes[handle]["status"])) for handle in starts)
    assert all("monitor" not in p for p in finishes.values())
    assert (finishes["billing"]["status"], finishes["billing"]["output"], finishes["nightly"]["status"]) == ("fail", "ValueError: card declined", "ok")
    [error] = recorder.items("/v1/errors")
    assert error["mechanism"]["type"] == "job" and error["event_id"] == finishes["billing"]["eventId"]
    warnings = [r.getMessage() for r in caplog.records if "more often than once a minute" in r.getMessage()]
    assert len(warnings) == 1 and "'fast'" in warnings[0]


def test_apscheduler_checks_in_every_job_when_asked(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="tasalio")
    _, starts, finishes = aps_run(heartbeats="all")
    assert {handle: p.get("monitor") for handle, p in starts.items()} == {
        **APS_NAMED,
        "reports-weekdays": {"name": "reports/weekdays", "schedule": "*/15 9,10,11,12,13,14,15,16,17 * * 1,2,3,4,5", "timezone": "Europe/Paris"},
        "sundays": {"name": "sundays", "schedule": "0 8 * * 0", "timezone": "Europe/Paris"},
        "hourly": {"name": "hourly", "interval_seconds": 3600},
    }
    assert set(finishes) == set(starts)
    warnings = sorted(r.getMessage() for r in caplog.records if "more often than once a minute" in r.getMessage())
    assert len(warnings) == 2 and "'fast'" in warnings[0] and "'tick'" in warnings[1]


def test_asgi_joins_a_header_a_proxy_split() -> None:
    from tasalio.asgi import TasalioMiddleware

    c = client(Recorder())
    seen: list[tuple[str | None, str | None]] = []

    async def app(scope: Any, receive: Any, send: Any) -> None:
        current = c.get_current_scope()
        seen.append((current.device_id, current.session_id))

    async def call(headers: list[tuple[bytes, bytes]]) -> None:
        await TasalioMiddleware(app, c)({"type": "http", "method": "GET", "path": "/", "headers": headers}, None, None)

    asyncio.run(call([(b"baggage", b"vendor=1"), (b"baggage", b"tasalio.device_id=d1,tasalio.session_id=s1")]))
    asyncio.run(call([(b"cookie", b"a=1"), (b"cookie", b"tsl_did=d2; tsl_ses=s2.1.2")]))
    assert seen == [("d1", "s1"), ("d2", "s2")]


def test_a_sync_exception_handler_still_runs_in_the_thread_pool() -> None:
    pytest.importorskip("fastapi")
    import threading

    from fastapi import FastAPI
    from starlette.responses import PlainTextResponse
    from starlette.testclient import TestClient

    from tasalio.fastapi import TasalioMiddleware

    recorder = Recorder()
    use(client(recorder))
    app = FastAPI()
    app.add_middleware(TasalioMiddleware)
    threads: list[str] = []

    def handler(request: Any, error: Exception) -> PlainTextResponse:
        threads.append(threading.current_thread().name)
        return PlainTextResponse("down", status_code=503)

    app.add_exception_handler(LookupError, handler)

    @app.get("/boom")
    async def boom() -> None:
        threads.append(threading.current_thread().name)
        raise LookupError("gone")

    with TestClient(app) as web:
        assert web.get("/boom").status_code == 503
    loop, pool = threads
    assert pool != loop
    assert tasalio._client is not None and tasalio._client.flush()
    assert [e["exceptions"][0]["value"] for e in recorder.items("/v1/errors")] == ["gone"]


def test_apscheduler_a_missed_run_is_not_kept_for_a_later_one() -> None:
    pytest.importorskip("apscheduler")
    from apscheduler.events import EVENT_JOB_EXECUTED, EVENT_JOB_MISSED, EVENT_JOB_SUBMITTED, JobExecutionEvent, JobSubmissionEvent
    from apscheduler.schedulers.background import BackgroundScheduler

    import tasalio.apscheduler

    recorder = Recorder()
    c = client(recorder, heartbeats=True)
    scheduler = BackgroundScheduler(timezone="UTC")
    tasalio.apscheduler.setup(scheduler, c)
    job = scheduler.add_job(tasalio.apscheduler.heartbeat("nightly")(aps_job), "cron", hour=3, args=["x"])
    at = datetime.datetime(2026, 1, 1, 3, tzinfo=datetime.timezone.utc)
    scheduler._dispatch_event(JobExecutionEvent(EVENT_JOB_MISSED, job.id, "default", at))
    scheduler._dispatch_event(JobSubmissionEvent(EVENT_JOB_SUBMITTED, job.id, "default", [at]))
    scheduler._dispatch_event(JobExecutionEvent(EVENT_JOB_EXECUTED, job.id, "default", at))
    assert c.flush()
    assert [p["status"] for p in check_ins(recorder)] == ["start", "ok"]


def test_apscheduler_each_run_is_a_unit_with_a_fresh_trace() -> None:
    pytest.importorskip("apscheduler")
    from apscheduler.schedulers.background import BackgroundScheduler

    import tasalio.apscheduler

    c = client(Recorder())
    traces: list[str | None] = []
    scheduler = BackgroundScheduler(timezone="UTC")
    tasalio.apscheduler.setup(scheduler, c)
    now = datetime.datetime.now(datetime.timezone.utc)
    for _ in range(2):
        scheduler.add_job(lambda: traces.append(c.get_current_scope().trace_id), "date", run_date=now)  # type: ignore[union-attr]
    scheduler.start()
    try:
        assert wait_for(lambda: len(traces) == 2)
    finally:
        scheduler.shutdown(wait=True)
    assert all(traces) and traces[0] != traces[1]


def test_apscheduler_a_failed_run_s_error_carries_the_run_s_trace() -> None:
    recorder, _, finishes = aps_run(True)
    [error] = recorder.items("/v1/errors")
    [run] = [s for s in recorder.items("/v1/traces") if s["name"] == "Billing retry"]
    assert (error["trace_id"], error["event_id"]) == (run["traceId"], finishes["billing"]["eventId"])


def test_an_eager_celery_task_continues_the_caller_s_trace_and_user() -> None:
    celery = pytest.importorskip("celery")
    import tasalio.celery

    recorder = Recorder()
    c = client(recorder)
    app = celery.Celery("eager", broker="memory://", backend="cache+memory://")
    app.conf.task_always_eager = True
    tasalio.celery.setup(c)

    @app.task(name="jobs.eager")
    def eager() -> None:
        raise ValueError("eager failed")

    unit = c._begin({"traceparent": "00-" + "c" * 32 + "-" + "d" * 16 + "-01"}, "GET", 2)
    c.set_user("u7")
    eager.delay()
    unit.finish()
    assert c.flush()
    [error] = recorder.items("/v1/errors")
    assert (error["user_id"], error["trace_id"]) == ("u7", "c" * 32)
