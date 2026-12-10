from __future__ import annotations

import logging
from typing import Any

import pytest
from helpers import Recorder, attrs, client, use

import tasalio

django_recorder = Recorder()


def django_setup() -> None:
    import django
    from django.conf import settings

    if settings.configured:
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


def django_views() -> list[Any]:
    from django.contrib.auth import login
    from django.contrib.auth.models import User
    from django.db import connection
    from django.http import Http404, HttpResponse
    from django.urls import path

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

    return [path("users/<int:pk>/", user), path("boom/", boom), path("missing/", missing), path("login/", sign_in),
            path("one/", one), path("whoami/", whoami), path("stream/", stream)]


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
