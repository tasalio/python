"""python -m tasalio test: sends an error, an event, a log and a span, and prints what ingest answered."""
from __future__ import annotations

import sys
import urllib.parse
from collections.abc import Mapping

import tasalio


def main(argv: list[str]) -> int:
    if argv[:1] != ["test"]:
        print("usage: python -m tasalio test   (reads TASALIO_KEY and TASALIO_HOST)")
        return 2
    return run(tasalio.init(default_integrations=False))


def run(client: tasalio.Client) -> int:
    """Sends one of each through client and prints ingest's answers. 0 when all were accepted."""
    if not client._active:
        print("tasalio: nothing sent. Set TASALIO_KEY to the project's secret key (tsl_sk_...).")
        return 1
    answers: list[tuple[str, int, bytes]] = []
    send = client._dispatcher.transport

    def transport(method: str, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> tuple[int, Mapping[str, str], bytes]:
        status, response_headers, raw = send(method, url, body, headers, timeout)
        answers.append((urllib.parse.urlsplit(url).path, status, raw))
        return status, response_headers, raw

    client._dispatcher.transport = transport
    try:
        raise RuntimeError("tasalio test error: this one is on purpose")
    except RuntimeError as error:
        client.capture_exception(error)
    client.track("tasalio_test", {"source": "python -m tasalio test"})
    client.logger.info("tasalio test log", {"source": "python -m tasalio test"})
    client.start_span("tasalio test span", lambda: None)
    ok = client.flush(15000)
    for product in ("logs", "traces"):
        if not client.products[product]:
            print(f"{product:8} not sent: it needs the secret key (tsl_sk_)")
    names = {"/v1/errors": "error", "/v1/batch": "event", "/v1/logs": "log", "/v1/traces": "span"}
    for path, status, raw in answers:
        if path in names:
            print(f"{names[path]:8} {path:11} {status} {raw.decode('utf-8', 'replace')[:300]}")
    if not answers:
        print(f"nothing reached {client.options.host}; run with TASALIO_DEBUG=1 to see why")
    print("all accepted" if ok else "not everything was accepted; see the answers above")
    client.close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
