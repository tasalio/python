from __future__ import annotations

import subprocess
import sys
import textwrap

import pytest


def test_otel_setup_exports_spans_with_identity() -> None:
    pytest.importorskip("opentelemetry.sdk")
    pytest.importorskip("opentelemetry.instrumentation.requests")
    code = textwrap.dedent("""
        import gzip, json, threading, http.server, requests, tasalio, tasalio.otel
        from opentelemetry import trace
        sent = []
        def transport(method, url, body, headers, timeout):
            if headers.get("Content-Encoding") == "gzip": body = gzip.decompress(body)
            sent.append((url, json.loads(body) if body else None))
            return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'
        class H(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200); self.end_headers()
            def log_message(self, *a): pass
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        c = tasalio.init(key="tsl_sk_x", host="https://h", transport=transport, default_integrations=False, integrations=[])
        assert tasalio.otel.setup()
        unit = c._begin({"baggage": "tasalio.device_id=d5,tasalio.session_id=s5"}, "GET", 2)
        with trace.get_tracer("app").start_as_current_span("handler") as span:
            c.set_user("u5")
            requests.get(f"http://127.0.0.1:{server.server_address[1]}/x")
            c.capture_message("inside")
            otel_trace = format(span.get_span_context().trace_id, "032x")
        c.start_span("own", lambda: None)
        unit.finish()
        c.flush()
        spans = [s for u, b in sent if u.endswith("/v1/traces") for rs in b["resourceSpans"] for ss in rs["scopeSpans"] for s in ss["spans"]]
        errors = [e for u, b in sent if u.endswith("/v1/errors") for e in b["errors"]]
        names = sorted(s["name"] for s in spans)
        handler = next(s for s in spans if s["name"] == "handler")
        identity = {a["key"]: a["value"]["stringValue"] for a in handler["attributes"] if a["key"].endswith(".id")}
        print(json.dumps({"names": names, "identity": identity, "trace": errors[0]["trace_id"] == otel_trace}))
    """)
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    out = result.stdout.strip().splitlines()[-1]
    assert out == '{"names": ["GET", "handler", "own"], "identity": {"device.id": "d5", "session.id": "s5"}, "trace": true}', out + result.stderr


def test_otel_span_urls_are_reduced() -> None:
    pytest.importorskip("opentelemetry.sdk")
    code = textwrap.dedent("""
        import gzip, json, tasalio, tasalio.otel
        from opentelemetry import trace
        sent = []
        def transport(method, url, body, headers, timeout):
            if headers.get("Content-Encoding") == "gzip": body = gzip.decompress(body)
            sent.append((url, json.loads(body) if body else None))
            return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'
        c = tasalio.init(key="tsl_sk_x", host="https://h", transport=transport, default_integrations=False, integrations=[])
        assert tasalio.otel.setup(instrument=False)
        url = "https://x.test/reset/abcdef0123456789abcdef?token=secret123&card=4111111111111111"
        with trace.get_tracer("app").start_as_current_span("GET", attributes={
            "url.full": url, "http.url": url, "url.path": "/reset/abcdef0123456789abcdef",
            "http.target": "/reset/abcdef0123456789abcdef?token=secret123", "url.query": "token=secret123&card=4111111111111111"}):
            pass
        c.flush()
        span = next(s for u, b in sent if u.endswith("/v1/traces") for rs in b["resourceSpans"] for ss in rs["scopeSpans"] for s in ss["spans"])
        print(json.dumps({a["key"]: a["value"]["stringValue"] for a in span["attributes"] if a["key"].startswith(("url.", "http."))}, sort_keys=True))
    """)
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-1] == (
        '{"http.target": "/reset/*", "http.url": "https://x.test/reset/*", "url.full": "https://x.test/reset/*", '
        '"url.path": "/reset/*", "url.query": "token=[Filtered]&card=[Filtered]"}'
    )


def test_otel_spans_pass_before_send_span_and_redaction() -> None:
    pytest.importorskip("opentelemetry.sdk")
    code = textwrap.dedent("""
        import gzip, json, tasalio, tasalio.otel
        from opentelemetry import trace
        sent = []
        def transport(method, url, body, headers, timeout):
            if headers.get("Content-Encoding") == "gzip": body = gzip.decompress(body)
            sent.append((url, json.loads(body) if body else None))
            return 202, {}, b'{"received":1,"rejected":0,"errors":[]}'
        def hook(span):
            return None if span["name"] == "drop" else {**span, "name": span["name"] + " password=hunter22"}
        c = tasalio.init(key="tsl_sk_x", host="https://h", transport=transport, default_integrations=False, integrations=[], before_send_span=hook)
        assert tasalio.otel.setup(instrument=False)
        tracer = trace.get_tracer("app")
        with tracer.start_as_current_span("keep"):
            pass
        with tracer.start_as_current_span("drop"):
            pass
        c.flush()
        print(json.dumps([s["name"] for u, b in sent if u.endswith("/v1/traces") for rs in b["resourceSpans"] for ss in rs["scopeSpans"] for s in ss["spans"]]))
    """)
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-1] == '["keep password=[Filtered]"]'
