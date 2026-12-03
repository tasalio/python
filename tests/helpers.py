from __future__ import annotations

import gzip
import json
import threading
import urllib.parse
from collections.abc import Mapping
from typing import Any

import tasalio


class Recorder:
    """An in-process ingest: every request, decoded."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.lock = threading.Lock()

    def __call__(self, method: str, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> tuple[int, dict[str, str], bytes]:
        if headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        path = urllib.parse.urlsplit(url).path
        try:
            parsed = json.loads(body) if body else None
        except ValueError:
            parsed = body.decode()
        with self.lock:
            self.requests.append({"path": path, "url": url, "body": parsed, "headers": dict(headers)})
        if path == "/v1/config":
            return 200, {}, b"{}"
        return (200, {}, b"{}") if path.startswith(("/v1/logs", "/v1/traces", "/v1/check-ins")) else (202, {}, b'{"received":1,"rejected":0,"errors":[]}')

    def items(self, path: str, key: str | None = None) -> list[Any]:
        out: list[Any] = []
        for request in self.requests:
            if request["path"] != path:
                continue
            body = request["body"]
            if path == "/v1/logs":
                out += [r for rl in body["resourceLogs"] for sl in rl["scopeLogs"] for r in sl["logRecords"]]
            elif path == "/v1/traces":
                out += [s for rs in body["resourceSpans"] for ss in rs["scopeSpans"] for s in ss["spans"]]
            else:
                out += body.get(key or ("errors" if path == "/v1/errors" else "batch")) or []
        return out

    def paths(self) -> list[str]:
        return [r["path"] for r in self.requests]


def attrs(item: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for a in item.get("attributes") or []:
        value = a["value"]
        out[a["key"]] = int(value["intValue"]) if "intValue" in value else next(iter(value.values()))
    return out


def client(recorder: Recorder, **options: Any) -> tasalio.Client:
    options.setdefault("disabled_integrations", ["logging", "excepthook", "threading", "asyncio", "atexit"])
    return tasalio.Client(key="tsl_sk_test", host="https://ingest.test", transport=recorder, **options)


def use(c: tasalio.Client) -> None:
    """Makes c the module-level client the framework adapters pick up."""
    tasalio._client = c
