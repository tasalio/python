"""Runs the example apps in docker compose against the spec's mock ingest and checks what reached it.

TASALIO_SPEC_DIR points at a checkout of tasalio/spec (default ../../spec). Exit code 0 when every app passed.
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
SPEC = os.environ.get("TASALIO_SPEC_DIR", os.path.join(ROOT, "..", "..", "spec"))
PORT = os.environ.get("MOCK_PORT", "18900")
MOCK = "http://127.0.0.1:" + PORT
APPS = {"django": 18901, "fastapi": 18902, "flask": 18903}
TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"


def get(url, headers=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def compose(*args):
    subprocess.run(["docker", "compose", "-f", os.path.join(ROOT, "docker-compose.yml"), *args], check=True)


def attrs(item):
    return {a["key"]: next(iter(a["value"].values())) for a in item.get("attributes") or []}


def collect():
    out = {"errors": [], "events": [], "identify": [], "logs": [], "spans": [], "checkins": []}
    for request in json.loads(get(MOCK + "/__requests")[1]):
        path, body = request["path"], request.get("body")
        if path == "/v1/errors":
            out["errors"] += body["errors"]
        elif path == "/v1/batch":
            out["events"] += body.get("batch") or []
            out["identify"] += body.get("identify") or []
        elif path in ("/v1/logs", "/v1/traces"):
            kind = "Logs" if path == "/v1/logs" else "Spans"
            for resource in body["resource" + kind]:
                service = attrs(resource["resource"])["service.name"]
                for scope in resource["scope" + kind]:
                    for item in scope["logRecords" if kind == "Logs" else "spans"]:
                        item["service"] = service
                        out[kind.lower()].append(item)
        elif path.startswith("/v1/check-ins/"):
            out["checkins"].append(path[len("/v1/check-ins/"):])
    return out


def web_checks(app, seen, route, extra):
    spans = [s for s in seen["spans"] if s["service"] == "e2e-" + app]
    server = next((s for s in spans if s["name"] == "GET " + route), None)
    boom = next((s for s in spans if s["name"].startswith("GET /boom")), None)
    error = next((e for e in seen["errors"] if e["exceptions"][0]["value"] == app + " boom"), None)
    event = next((e for e in seen["events"] if e["name"] == app + " viewed user"), None)
    log = next((r for r in seen["logs"] if r["service"] == "e2e-" + app and r["body"]["stringValue"] == app + " loaded user"), None)
    checks = {
        "request span with route": server is not None and attrs(server).get("http.response.status_code") in (200, "200"),
        "5xx span is an error": boom is not None and boom["status"]["code"] == 2,
        "outgoing span under the request": server is not None and any(
            s["kind"] == 3 and s.get("parentSpanId") == server["spanId"] for s in spans),
        "error from the framework": error is not None and error["mechanism"] == {"type": "framework", "handled": False, "synthetic": False}
        and error["exceptions"][0]["stack"][-1]["in_app"] and error["context"].get("$route", "").startswith("/boom"),
        "event with request identity": event is not None and event.get("context", {}).get("$route") == route,
        "log on the request trace": log is not None and server is not None and log.get("traceId") == server["traceId"],
    }
    checks.update(extra(seen, spans, server, event))
    return checks


def django_extra(seen, spans, server, event):
    login = next((e for e in seen["errors"] if e["exceptions"][0]["value"] == "django after login"), None)
    return {
        "baggage identity on the event": event is not None and event.get("device_id") == "d-django" and event.get("session_id") == "s-django",
        "ORM query span": any(attrs(s).get("db.system.name") == "sqlite" and s.get("parentSpanId") == (server or {}).get("spanId") for s in spans),
        "user on errors after login": login is not None and login.get("user_id") == "1" and login.get("device_id") == "d-login",
        "login linked to the device": any(i.get("user_id") == "1" and i.get("device_id") == "d-login" for i in seen["identify"]),
    }


def fastapi_extra(seen, spans, server, event):
    logged = next((e for e in seen["errors"] if e["exceptions"][0]["value"] == "'fastapi logged'"), None)
    return {
        "baggage identity on the event": event is not None and event.get("device_id") == "d-fastapi",
        "logger.exception is an error": logged is not None and logged["mechanism"]["type"] == "logger",
    }


def flask_extra(seen, spans, server, event):
    return {"continues the incoming trace": server is not None and server["traceId"] == TRACE and server.get("parentSpanId") == "00f067aa0ba902b7"}


def celery_checks(seen):
    spans = [s for s in seen["spans"] if s["service"] == "e2e-celery"]
    error = next((e for e in seen["errors"] if e["exceptions"][0]["value"] == "celery job failed"), None)
    return {
        "task spans": any(s["name"] == "tasks.ok" and s["kind"] == 5 for s in spans) and any(s["name"] == "tasks.fail" and s["status"]["code"] == 2 for s in spans),
        "failed task is an error": error is not None and error["mechanism"]["type"] == "job" and error["context"]["celery"]["task"] == "tasks.fail",
        "event from a task": any(e["name"] == "celery job ran" for e in seen["events"]),
        "beat heartbeats ok": any(c.startswith("e2e-ok/start") for c in seen["checkins"]) and any(c.split("?")[0] == "e2e-ok" for c in seen["checkins"]),
        "beat heartbeats fail": any(c.split("?")[0] == "e2e-fail/fail" for c in seen["checkins"]),
    }


def main():
    mock = subprocess.Popen(["node", os.path.join(SPEC, "mock-ingest", "server.mjs"), PORT])
    try:
        compose("up", "-d", "--build", "--remove-orphans")
        for app, port in APPS.items():
            for attempt in range(120):
                try:
                    get("http://127.0.0.1:%d/boom" % port)
                    break
                except OSError:
                    if attempt == 119:
                        raise SystemExit(app + " did not start")
                    time.sleep(1)
        urllib.request.urlopen(urllib.request.Request(MOCK + "/__reset", method="POST"))
        get("http://127.0.0.1:18901/users/7/", {"baggage": "tasalio.device_id=d-django,tasalio.session_id=s-django"})
        get("http://127.0.0.1:18901/boom/")
        get("http://127.0.0.1:18901/login/", {"cookie": "tsl_did=d-login"})
        get("http://127.0.0.1:18902/users/5", {"baggage": "tasalio.device_id=d-fastapi"})
        get("http://127.0.0.1:18902/boom")
        get("http://127.0.0.1:18902/logged")
        get("http://127.0.0.1:18903/users/3", {"traceparent": "00-%s-00f067aa0ba902b7-01" % TRACE})
        get("http://127.0.0.1:18903/boom")
        results = {}
        deadline = time.time() + 60
        while True:
            seen = collect()
            results = {
                "django": web_checks("django", seen, "/users/<int:pk>/", django_extra),
                "fastapi": web_checks("fastapi", seen, "/users/{user_id}", fastapi_extra),
                "flask": web_checks("flask", seen, "/users/<int:user_id>", flask_extra),
                "celery": celery_checks(seen),
            }
            if all(all(c.values()) for c in results.values()) or time.time() > deadline:
                break
            time.sleep(2)
        for app, checks in results.items():
            print("%-8s %s" % (app, "pass" if all(checks.values()) else "FAIL"))
            for name, ok in checks.items():
                print("  %s %s" % ("ok  " if ok else "FAIL", name))
        if not all(all(c.values()) for c in results.values()):
            subprocess.run(["docker", "compose", "-f", os.path.join(ROOT, "docker-compose.yml"), "logs", "--tail", "60"])
            return 1
        return 0
    finally:
        mock.terminate()
        if not os.environ.get("KEEP"):
            compose("down", "-t", "2")


if __name__ == "__main__":
    sys.exit(main())
