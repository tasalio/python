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


SIGNALS = (("error", "errors", "/v1/errors"), ("event", "events", "/v1/batch"), ("log", "logs", "/v1/logs"), ("span", "traces", "/v1/traces"))


def run(client: tasalio.Client) -> int:
    """Sends one of each through client and prints ingest's answers. 0 when every signal that is on was accepted."""
    if not client._active:
        why = ("Tasalio is switched off (enabled is false)" if not client.options.enabled
               else "the key is missing, set TASALIO_KEY" if not client.options.key
               else "run with TASALIO_DEBUG=1 to see why")
        print(f"nothing was sent: {why}")
        return 1
    answers: list[tuple[str, int, bytes]] = []
    send = client._dispatcher.transport

    def transport(method: str, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> tuple[int, Mapping[str, str], bytes]:
        status, response_headers, raw = send(method, url, body, headers, timeout)
        answers.append((urllib.parse.urlsplit(url).path, status, raw))
        return status, response_headers, raw

    def span() -> None:
        # Sampled whatever traces_sample_rate is: the test is of the setup, not of the rate.
        client.get_current_scope().sampled = True
        client.start_span("tasalio test span", lambda: None)

    client._dispatcher.transport = transport
    try:
        raise RuntimeError("tasalio test error: this one is on purpose")
    except RuntimeError as error:
        client.capture_exception(error)
    client.track("tasalio_test", {"source": "python -m tasalio test"})
    client.logger.info("tasalio test log", {"source": "python -m tasalio test"})
    client.enter_scope(span)
    ok = client.flush(15000)
    public = client._dispatcher.key.startswith("tsl_pk_")
    for name, product, path in SIGNALS:
        got = [(status, raw) for answered, status, raw in answers if answered == path]
        if not getattr(client.options, product):
            print(f"{name:8} off: the {product} option is false")
        elif public and product in ("logs", "traces"):
            ok = False
            print(f"{name:8} not sent: logs and spans need the secret key (tsl_sk_...)")
        elif not client.products[product]:
            print(f"{name:8} off: switched off in the project's settings")
        elif not got:
            ok = False
            print(f"{name:8} not sent; run with TASALIO_DEBUG=1 to see why")
        else:
            for status, raw in got:
                print(f"{name:8} {path:11} {status} {raw.decode('utf-8', 'replace')[:300]}")
    print("all accepted" if ok else "not everything was accepted; see the lines above")
    client.close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
