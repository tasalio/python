from __future__ import annotations

import base64
import contextvars
import email.utils
import functools
import gzip
import http.client
import json
import os
import random
import socket
import ssl
import threading
import time
import urllib.parse
import urllib.request
from collections import Counter, deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

VERSION = "0.4.1"
USER_AGENT = "tasalio-python/" + VERSION

Transport = Callable[[str, str, bytes, Mapping[str, str], float], "tuple[int, Mapping[str, str], bytes]"]
Say = Callable[[str, str, str], None]

MAX_REQUEST_BYTES = 5 * 1024 * 1024 - 64 * 1024
MONTHLY_HOLD = 6 * 3600.0
MAX_HOLD = 3600.0
NETWORK_HOLD = 300.0
MAX_ATTEMPTS = 10
MAX_PINGS = 100
PING_ATTEMPTS = 3
PENDING, ACCEPTED, FAILED = 0, 1, 2
# A connection the far end dropped, in each OS's words: a reset (and http.client's RemoteDisconnected), Windows' abort, a broken pipe.
DROPPED = (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)

# Set while the SDK itself is sending, so the outgoing-request instrumentation leaves it alone.
sending: contextvars.ContextVar[bool] = contextvars.ContextVar("tasalio_sending", default=False)


@dataclass(frozen=True)
class Stream:
    path: str
    categories: tuple[str, ...]
    max_items: int
    otlp: bool = False


ERRORS = Stream("/v1/errors", ("error",), 50)
EVENTS = Stream("/v1/batch", ("event", "identify"), 1000)
LOGS = Stream("/v1/logs", ("log",), 1000, otlp=True)
SPANS = Stream("/v1/traces", ("span",), 1000, otlp=True)
STREAMS = (ERRORS, EVENTS, LOGS, SPANS)


class Entry:
    __slots__ = ("attempts", "category", "json", "scope", "state")

    def __init__(self, json_text: str, category: str, scope: str | None = None) -> None:
        self.json = json_text
        self.category = category
        self.scope = scope
        self.attempts = 0
        self.state = PENDING


class Ping:
    """One heartbeat check-in waiting to be sent: by handle to /v1/check-ins, or a token's ping on its own route."""

    __slots__ = ("attempts", "body", "headers", "not_before", "status", "target", "url")

    def __init__(self, target: str, status: str, url: str, body: bytes, headers: dict[str, str]) -> None:
        self.target = target
        self.status = status
        self.url = url
        self.body = body
        self.headers = headers
        self.attempts = 0
        self.not_before = 0.0


@dataclass
class Decision:
    action: str
    wait: float = 0.0
    code: str = ""
    categories: list[str] = field(default_factory=list)
    billing: bool = False
    network: bool = False
    local: bool = False


def decide(status: int, body: Any, headers: Mapping[str, str], otlp: bool = False, now: float | None = None) -> Decision:
    """responses.json as a function: what to do with one answer from ingest."""
    if status == 0:
        return Decision("retry", code="network", local=True)
    if 300 <= status < 400:
        # Whatever its body: most servers send a redirect with an HTML page.
        return Decision("shutdown", code="redirect")
    if "text/html" in (_header(headers, "content-type") or "").lower():
        # Ingest never answers HTML: this is a captive portal or a proxy, whatever status it chose.
        return Decision("retry", NETWORK_HOLD, "html", network=True)
    payload = body if isinstance(body, dict) else {}
    code = str(payload.get("error") or payload.get("message") or "") or f"http_{status}"
    retry_after = min(parse_retry_after(_header(headers, "retry-after"), now), MAX_HOLD)
    if 200 <= status < 300:
        return Decision("drop", code="ok")
    if status == 400:
        return Decision("degrade" if "gzip" in code.lower() else "drop", code=code)
    if status == 403 and otlp:
        # OTLP's 403 is a cap, a full disk or a key without the otlp scope: each ends or costs nothing to ask again.
        return Decision("hold", MAX_HOLD, code)
    if status in (401, 403):
        # Only ingest's own refusal stops sending: a proxy's 403 says nothing about the key.
        return Decision("shutdown", code=code) if payload.get("error") else Decision("retry", NETWORK_HOLD, code, network=True)
    if status == 413:
        return Decision("split", code=code)
    if status == 429:
        billing = code in ("monthly_cap_exceeded", "monthly_error_cap_exceeded")
        seconds, named = parse_categories(_header(headers, "x-ratelimit-categories"))
        wait = seconds if seconds > 0 else parse_retry_after(_header(headers, "retry-after"), now)
        if billing:
            wait = min(wait, MONTHLY_HOLD) if wait > 0 else MONTHLY_HOLD
        return Decision("hold", wait if billing else min(wait, MAX_HOLD), code, named, billing)
    if 400 <= status < 500 and (otlp or status != 408):
        return Decision("drop", code=code)
    if retry_after > 0:
        return Decision("retry", retry_after, code)
    # Ingest's own 503 asks for ten seconds; a proxy's 408 or 503 gets the same floor, which only an explicit flush lifts.
    return Decision("retry", 10.0 if status in (408, 503) else 0.0, code, local=True)


def hold_categories(endpoint: tuple[str, ...], named: list[str]) -> list[str]:
    narrowed = [c for c in endpoint if c in named]
    return narrowed or list(endpoint)


def parse_retry_after(value: str | None, now: float | None = None) -> float:
    if not value or not value.strip():
        return 0.0
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        at = email.utils.parsedate_to_datetime(value).timestamp()
    except (TypeError, ValueError, IndexError):
        return 0.0
    return max(0.0, float(int(at - (time.time() if now is None else now) + 0.999)))


def parse_categories(value: str | None) -> tuple[float, list[str]]:
    if not value or not value.strip():
        return 0.0, []
    seconds, _, names = value.partition(":")
    try:
        wait = max(0.0, float(seconds)) if seconds.strip() else 0.0
    except ValueError:
        wait = 0.0
    return wait, [n.strip() for n in names.split(";") if n.strip()]


def _header(headers: Mapping[str, str], name: str) -> str | None:
    for key, value in headers.items():
        if key.lower() == name:
            return value
    return None


class HttpTransport:
    """Sends over one kept-alive connection per process, made again after an error or a fork. Never follows redirects.

    The proxy comes from the environment and is looked up once, here: a lookup in a forked child can crash on macOS.
    """

    def __init__(self, host: str, ca_certs: str | None, say: Say) -> None:
        self.ca_certs = ca_certs or os.environ.get("SSL_CERT_FILE") or os.environ.get("REQUESTS_CA_BUNDLE")
        self.say = say
        parts = urllib.parse.urlsplit(host)
        self.proxies = {parts.netloc: _proxy(parts)}
        self.pid = -1

    def _fresh(self) -> None:
        # Made in the process that sends, so gevent workers forked from a --preload master get patched primitives.
        self.pid = os.getpid()
        self.lock = threading.Lock()
        self.conn: tuple[tuple[str, str], http.client.HTTPConnection] | None = None
        self.context: ssl.SSLContext | None = None

    def __call__(self, method: str, url: str, body: bytes, headers: Mapping[str, str], timeout: float) -> tuple[int, Mapping[str, str], bytes]:
        if self.pid != os.getpid():
            self._fresh()
        ends = time.monotonic() + timeout
        outcome: list[Any] = []
        conns: list[http.client.HTTPConnection] = []
        attempt = functools.partial(self._attempt, outcome, conns, method, url, body, headers, timeout)
        # A socket timeout bounds each read, not the request, and nothing bounds a DNS lookup, so the request runs
        # on its own thread and is given up at the deadline, however late that thread starts.
        worker = threading.Thread(target=contextvars.copy_context().run, args=(attempt,), name="tasalio-request", daemon=True)
        try:
            worker.start()
        except RuntimeError:
            attempt()
        else:
            worker.join(max(0.0, ends - time.monotonic()))
        if not outcome:
            for conn in conns:
                _abort(conn)
            raise TimeoutError(f"no answer within {timeout:.2f}s")
        if isinstance(outcome[0], BaseException):
            raise outcome[0]
        return outcome[0]  # type: ignore[no-any-return]

    def _attempt(self, outcome: list[Any], conns: list[http.client.HTTPConnection], method: str, url: str, body: bytes,
                 headers: Mapping[str, str], timeout: float) -> None:
        try:
            if not self.lock.acquire(blocking=False):
                outcome.append(self._request(method, url, body, headers, timeout, False, conns))
                return
            try:
                outcome.append(self._request(method, url, body, headers, timeout, True, conns))
            finally:
                self.lock.release()
        except BaseException as error:
            outcome.append(error)

    def _request(self, method: str, url: str, body: bytes, headers: Mapping[str, str], timeout: float,
                 keep: bool, conns: list[http.client.HTTPConnection]) -> tuple[int, Mapping[str, str], bytes]:
        parts = urllib.parse.urlsplit(url)
        if parts.netloc not in self.proxies:
            self.proxies[parts.netloc] = _proxy(parts)
        proxy = self.proxies[parts.netloc]
        key = (parts.scheme, parts.netloc)
        reused = keep and self.conn is not None and self.conn[0] == key
        conn = self.conn[1] if reused and self.conn else self._connect(parts, proxy, timeout)
        conns.append(conn)
        if keep:
            self.conn = None
        target = url if proxy and parts.scheme == "http" else (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        try:
            conn.timeout = timeout
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
            extra = {"Proxy-Authorization": proxy[2]} if proxy and proxy[2] and parts.scheme == "http" else {}
            conn.request(method, target, body=body if method == "POST" else None, headers={**headers, **extra})
            response = conn.getresponse()
            data = response.read(65537)
        except DROPPED:
            conn.close()
            if reused:
                return self._request(method, url, body, headers, timeout, keep, conns)
            raise
        except BaseException:
            conn.close()
            raise
        if keep and not response.will_close and len(data) <= 65536:
            self.conn = (key, conn)
        else:
            conn.close()
        return response.status, dict(response.getheaders()), data[:65536]

    def _connect(self, parts: urllib.parse.SplitResult, proxy: tuple[str, int, str | None] | None, timeout: float) -> http.client.HTTPConnection:
        host, port = parts.hostname or "", parts.port
        if parts.scheme != "https":
            return http.client.HTTPConnection(*(proxy[:2] if proxy else (host, port)), timeout=timeout)
        if self.context is None:
            self.context = self._ssl()
        if not proxy:
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=self.context)
        conn = http.client.HTTPSConnection(proxy[0], proxy[1], timeout=timeout, context=self.context)
        conn.set_tunnel(host, port, headers={"Proxy-Authorization": proxy[2]} if proxy[2] else None)
        return conn

    def _ssl(self) -> ssl.SSLContext:
        if self.ca_certs:
            try:
                if os.path.isdir(self.ca_certs):
                    return ssl.create_default_context(capath=self.ca_certs)
                return ssl.create_default_context(cafile=self.ca_certs)
            except (OSError, ssl.SSLError) as error:
                self.say("warn", "ca_certs", f"could not load the CA bundle {self.ca_certs!r} ({error}); using the system's certificates")
        return ssl.create_default_context()


def _abort(conn: http.client.HTTPConnection) -> None:
    try:
        if conn.sock is not None:
            conn.sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def _proxy(parts: urllib.parse.SplitResult) -> tuple[str, int, str | None] | None:
    """(host, port, Proxy-Authorization) from HTTPS_PROXY / HTTP_PROXY and NO_PROXY, or None."""
    try:
        if not parts.hostname or urllib.request.proxy_bypass(parts.hostname):
            return None
        raw = urllib.request.getproxies().get(parts.scheme)
        if not raw:
            return None
        proxy = urllib.parse.urlsplit(raw if "://" in raw else "http://" + raw)
        auth = None
        if proxy.username:
            secret = f"{urllib.parse.unquote(proxy.username)}:{urllib.parse.unquote(proxy.password or '')}"
            auth = "Basic " + base64.b64encode(secret.encode()).decode()
        return proxy.hostname or "", proxy.port or 80, auth
    except Exception:
        return None


class Dispatcher:
    """Queues per endpoint and the one send loop. Every send goes through drain(), one at a time."""

    def __init__(self, host: str, key: str, transport: Transport, say: Say, max_queue: int, flush_at: int,
                 request_timeout: float, context: dict[str, Any], resource: dict[str, Any], wake: Callable[[], None],
                 max_bytes: int = 16 * 1024 * 1024, max_batch: int = 1000) -> None:
        self.host = host.rstrip("/")
        self.key = key
        self.transport = transport
        self.say = say
        self.max_queue = max_queue
        self.max_bytes = max_bytes
        self.max_batch = max_batch
        self.flush_at = flush_at
        self.request_timeout = request_timeout
        self.context = json.dumps(context, separators=(",", ":"))
        self._resource = resource
        self.wake = wake
        self.gzip = True
        self.stopped = False
        self.off: set[Stream] = set()
        self.paused: set[Stream] = set()
        self.dead: set[str] = set()
        self.refused: set[str] = set()
        # The heartbeat schedule's clock and its waits, which a test moves by hand.
        self.now = time.monotonic
        self.sleep = time.sleep
        self.overhead: dict[str, float] = {}
        self.next_overhead = 0.0
        self.next_report = 0.0
        self.reset()

    def reset(self) -> None:
        # Re-entrant: a garbage-collector finalizer that logs while this thread holds the lock must not deadlock it.
        self.lock = threading.RLock()
        self.send_lock = threading.Lock()
        self.queues: dict[Stream, deque[Entry]] = {s: deque() for s in STREAMS}
        self.bytes = 0
        self.pings: deque[Ping] = deque()
        self.reports: Counter[tuple[str, str]] = Counter()
        self.until: dict[str, float] = {}
        self.strikes: dict[str, int] = {}
        self.retrying: set[Stream] = set()
        self.backoff: set[str] = set()
        self.batch: dict[Stream, int] = {}
        self.resource = json.dumps({"attributes": otlp_attributes({**self._resource, "process.pid": os.getpid()})}, separators=(",", ":"))

    def count(self, reason: str, category: str, n: int = 1) -> None:
        with self.lock:
            self.reports[(reason, category)] += n

    def measure(self, name: str, value: float) -> None:
        with self.lock:
            self.overhead[name] = self.overhead.get(name, 0) + value

    def pending(self) -> int:
        return sum(len(q) for q in self.queues.values()) + len(self.pings)

    def ping(self, ping: Ping) -> bool:
        """Queue a check-in. False when 100 already wait: the newest goes, since an older one may be a start whose finish is sent."""
        with self.lock:
            if ping.target in self.dead:
                return True
            if len(self.pings) >= MAX_PINGS:
                return False
            self.pings.append(ping)
        self.wake()
        return True

    def ping_due(self) -> float:
        """Seconds until the next waiting check-in may be tried."""
        with self.lock:
            return max(0.0, self.pings[0].not_before - self.now()) if self.pings and not self.stopped else float("inf")

    def enqueue(self, stream: Stream, entry: Entry) -> bool:
        with self.lock:
            if self.stopped or stream in self.off or stream in self.paused:
                return False
            queues = self.queues
            queue = queues[stream]
            queue.append(entry)
            # ponytail: characters stand in for UTF-8 bytes, exact for ASCII; encode here if non-ASCII payloads must be bounded exactly.
            self.bytes += len(entry.json)
            if stream.otlp:
                if len(queue) > self.max_queue:
                    self._overflow(queue)
            else:
                events, errors = queues[EVENTS], queues[ERRORS]
                while len(events) + len(errors) > self.max_queue:
                    self._overflow(events or errors)
            while self.bytes > self.max_bytes:
                # Spans go first, then logs, then events; an error only when nothing else is left.
                self._overflow(queues[SPANS] or queues[LOGS] or queues[EVENTS] or queues[ERRORS])
            waiting = len(queues[EVENTS]) + len(queues[ERRORS]) + len(queues[LOGS]) + len(queues[SPANS])
            if waiting > self.overhead.get("queue_high_water", 0):
                self.overhead["queue_high_water"] = waiting
            full = len(queue) >= self.flush_at
        if full:
            self.wake()
        return entry.state != FAILED

    def _overflow(self, queue: deque[Entry]) -> None:
        victim = queue.popleft()
        victim.state = FAILED
        self.bytes -= len(victim.json)
        self.count("queue_overflow", victim.category)

    def abandon(self, reason: str) -> None:
        with self.lock:
            for queue in self.queues.values():
                for entry in queue:
                    entry.state = FAILED
                    self.count(reason, entry.category)
                queue.clear()
            self.bytes = 0
            self.pings.clear()

    def held(self, stream: Stream) -> bool:
        now = self.now()
        return any(self.until.get(c, 0.0) > now for c in stream.categories)

    def drain(self, deadline: float, asked: bool = False) -> bool:
        """Send what is queued now. True when every one of those records was accepted.

        A flush the app asked for tries again at once what only the local backoff holds; a wait the server set stays.
        """
        if not self.send_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            return False
        try:
            if asked:
                for category in self.backoff:
                    self.until.pop(category, None)
                self.backoff.clear()
            if self.stopped:
                return False
            with self.lock:
                owed = {id(e): e for q in self.queues.values() for e in q}
            # Errors first, so a crash is reported before anything else spends the budget; check-ins before the bulk.
            reported = self._drain_stream(ERRORS, owed, deadline, asked)
            pinged = self._drain_pings(deadline)
            for stream in (EVENTS, LOGS, SPANS):
                reported |= self._drain_stream(stream, owed, deadline, asked)
            now = time.monotonic()
            # A report alone goes at most once a minute, unless the app flushes: a worker drains after every job.
            if self.reports and not reported and not self.stopped and not self.held(EVENTS) and (asked or now >= self.next_report):
                self.next_report = now + 60
                self._send_report(deadline)
            return pinged and not self.stopped and all(e.state == ACCEPTED for e in owed.values())
        finally:
            self.send_lock.release()

    def _drain_pings(self, deadline: float) -> bool:
        """Check-ins go in the order they were made, and one is tried up to three times before the next: a start never lands after its finish."""
        ok = True
        while True:
            with self.lock:
                while self.pings and self.pings[0].target in self.dead:
                    self.pings.popleft()
                if not self.pings:
                    return ok
                ping = self.pings[0]
            wait = ping.not_before - self.now()
            left = deadline - time.monotonic()
            if left <= 0 or wait >= left:
                return False
            if wait > 0:
                self.sleep(wait)
            status, answer = self._send_ping(ping, min(self.request_timeout, left))
            ping.attempts += 1
            if (status in (0, 408) or status >= 500) and ping.attempts < PING_ATTEMPTS:
                ping.not_before = self.now() + ping.attempts
                continue
            with self.lock:
                if self.pings and self.pings[0] is ping:
                    self.pings.popleft()
            if 200 <= status < 300:
                refused = answer.get("config_refused") if isinstance(answer, dict) else None
                if refused and ping.target not in self.refused:
                    self.refused.add(ping.target)
                    self.say("warn", f"check_in:config:{ping.target}", f"the check-in counted, but ingest refused the monitor config: {str(refused)[:300]}")
                continue
            ok = False
            code = str(answer.get("error") or "") if isinstance(answer, dict) else ""
            if status == 404:
                with self.lock:
                    self.dead.add(ping.target)
                self.say("error", f"check_in:404:{len(self.dead)}",
                         "no heartbeat has this handle or token, so it is not checked in again. Pass monitor= to create it from code")
            elif status in (400, 403):
                self.say("error", f"check_in:{status}:{code}", f"ingest refused a check-in ({status} {code}); it is not sent again")
            else:
                self.say("warn", f"check_in:{status}", f"a check-in ({ping.status}) was not accepted (status {status}) and is dropped")

    def _send_ping(self, ping: Ping, timeout: float) -> tuple[int, Any]:
        token = sending.set(True)
        try:
            status, _, raw = self.transport("POST", ping.url, ping.body, ping.headers, max(0.05, timeout))
            return int(status), _json(raw or b"")
        except Exception as error:
            self.say("debug", "check_in:network", f"a check-in failed: {error!r}")
            return 0, None
        finally:
            sending.reset(token)

    def _drain_stream(self, stream: Stream, owed: dict[int, Entry], deadline: float, asked: bool) -> bool:
        limit = stream.max_items
        reported = False
        while not self.stopped and time.monotonic() < deadline:
            if self.held(stream):
                wait = max(self.until.get(c, 0.0) for c in stream.categories) - self.now()
                # A flush the app waits on tries again within its budget; the sender comes back on its own.
                if asked and stream in self.retrying and wait < deadline - time.monotonic():
                    self.sleep(max(0.0, wait))
                    continue
                break
            chunk = self._take(stream, owed, min(limit, self.batch.get(stream, self.max_batch)))
            if not chunk:
                break
            reported |= not stream.otlp
            try:
                outcome = self._send_chunk(stream, chunk, deadline)
            except Exception as error:
                self.say("warn", f"internal:{stream.path}", f"{len(chunk)} record(s) for {stream.path} were dropped by an SDK fault: {error!r}")
                self._finish(chunk, FAILED, "send_error")
                outcome = "done"
            if outcome == "split":
                limit = max(1, len(chunk) // 2)
            elif outcome == "stop":
                break
        return reported

    def _take(self, stream: Stream, owed: dict[int, Entry], limit: int) -> list[Entry]:
        # What a drain owes is always the front of the queue: new records join at the back.
        with self.lock:
            queue = self.queues[stream]
            chunk: list[Entry] = []
            size = 0
            while queue and len(chunk) < limit:
                entry = queue[0]
                if id(entry) not in owed or (chunk and size + len(entry.json) > MAX_REQUEST_BYTES):
                    break
                chunk.append(queue.popleft())
                size += len(entry.json)
            self.bytes -= size
            return chunk

    def _put_back(self, stream: Stream, chunk: list[Entry]) -> None:
        with self.lock:
            self.queues[stream].extendleft(reversed(chunk))
            self.bytes += sum(len(e.json) for e in chunk)

    def _finish(self, chunk: list[Entry], state: int, reason: str | None = None) -> None:
        for entry in chunk:
            entry.state = state
            if reason:
                self.count(reason, entry.category)

    def _send_chunk(self, stream: Stream, chunk: list[Entry], deadline: float) -> str:
        body, taken = self._build(stream, chunk)
        use_gzip = self.gzip
        while True:
            status, headers, raw, cut = self._send(stream.path, body, use_gzip, deadline)
            answer = _json(raw)
            decision = decide(status, answer, headers, stream.otlp)
            action = decision.action
            if action == "degrade" and use_gzip:
                self.say("warn", "gzip", "the server could not inflate a compressed request; sending uncompressed from now on")
                self.gzip = use_gzip = False
                continue
            self.retrying.discard(stream)
            self.backoff.difference_update(stream.categories)
            if decision.network:
                # Not ingest's answer: nothing was stored, and none of the retry budget is spent on a portal or a proxy.
                until = self.now() + decision.wait
                for category in stream.categories:
                    self.until[category] = max(self.until.get(category, 0.0), until)
                self.say("warn", "not_ingest", f"{stream.path} was answered by something that is not ingest ({status} {decision.code}), "
                         "a captive portal or a proxy; what is queued is kept and tried again in five minutes")
                self._put_back(stream, chunk)
                return "hold"
            if action == "drop" and decision.code == "ok":
                self.batch.pop(stream, None)
                self._succeeded(stream)
                self._commit(taken)
                rejected = self._diagnose(stream, chunk, answer)
                for i, entry in enumerate(chunk):
                    entry.state = FAILED if i in rejected else ACCEPTED
                    if i in rejected:
                        self.count("invalid", entry.category)
                return "done"
            if action in ("drop", "degrade"):
                self._succeeded(stream)
                self.say("warn", f"refused:{stream.path}", f"ingest refused a {stream.path} request ({decision.code}); {len(chunk)} record(s) dropped")
                self._finish(chunk, FAILED, "invalid")
                return "done"
            if action == "shutdown":
                if stream.otlp and decision.code != "redirect":
                    self.off.add(stream)
                    self.say("error", f"otlp:{stream.path}",
                             f"ingest refused {stream.path} ({decision.code}); it needs the project's secret key (tsl_sk_). Not sent again")
                    self._finish(chunk, FAILED, "invalid")
                    return "done"
                self.stopped = True
                if decision.code == "redirect":
                    self._put_back(stream, chunk)
                    self.say("error", "redirect", f"ingest answered with a redirect ({status}); it was not followed and nothing more is sent. "
                             "Point host at the ingest address itself")
                else:
                    self._finish(chunk, FAILED, "send_error")
                    self.abandon("send_error")
                    self.say("error", "key", f"the key was refused ({decision.code}); nothing more is sent")
                return "stop"
            if action == "split":
                if len(chunk) == 1:
                    self.say("warn", "too_large", f"dropped one {stream.path} record the server refused as too large")
                    self._finish(chunk, FAILED, "invalid")
                    return "done"
                self._put_back(stream, chunk)
                return "split"
            if action == "hold":
                held = hold_categories(stream.categories, decision.categories)
                self._hold(held, decision.wait if decision.wait > 0 else self._schedule(held[0]))
                if decision.billing:
                    self.say("error", "billing", f"the monthly cap was reached ({decision.code}); sending pauses and is tried again at most every six hours")
                else:
                    self.say("debug", f"hold:{stream.path}", f"rate limited on {stream.path} ({decision.code}); holding {', '.join(held)}")
                self._put_back(stream, chunk)
                return "hold"
            if cut:
                # A batch half the size has a better chance on a slow link; a refused connection says nothing of its speed.
                self.batch[stream] = max(1, len(chunk) // 2)
            attempts = 0
            for entry in chunk:
                entry.attempts += 1
                attempts = max(attempts, entry.attempts)
            if attempts >= MAX_ATTEMPTS:
                self.say("warn", f"gave_up:{stream.path}", f"{len(chunk)} record(s) dropped after {attempts} failed attempts ({decision.code})")
                self._finish(chunk, FAILED, "send_error")
                self._succeeded(stream)
                return "done"
            self._hold(list(stream.categories), max(decision.wait, self._schedule(stream.categories[0])))
            if status:
                # An answer came back quickly, so a retry within the flush's budget is worth it; no answer is left to the sender.
                self.retrying.add(stream)
            if decision.local:
                self.backoff.update(stream.categories)
            self.say("debug", f"retry:{stream.path}", f"{stream.path} failed ({decision.code}); retrying later")
            self._put_back(stream, chunk)
            return "retry"

    def _schedule(self, category: str) -> float:
        strikes = self.strikes.get(category, 0)
        raw = min(1800.0, 1.0 * 2 ** max(0, strikes - 1))
        return float(max(0.5, raw + (random.random() - 0.5) * raw))

    def _hold(self, categories: list[str], seconds: float) -> None:
        until = self.now() + min(seconds, MONTHLY_HOLD)
        for category in categories:
            self.strikes[category] = self.strikes.get(category, 0) + 1
            self.until[category] = max(self.until.get(category, 0.0), until)

    def _succeeded(self, stream: Stream) -> None:
        for category in stream.categories:
            self.strikes.pop(category, None)
            self.until.pop(category, None)

    def _diagnose(self, stream: Stream, chunk: list[Entry], answer: Any) -> set[int]:
        if not isinstance(answer, dict):
            return set()
        for key in ("traits_dropped", "identify_ignored", "suppressed", "capped"):
            if answer.get(key):
                self.say("warn", f"server:{key}", f"ingest reported {key}: {json.dumps(answer[key])[:500]}")
        errors = answer.get("errors")
        if not isinstance(errors, list) or not errors:
            return set()
        positions = [i for i, e in enumerate(chunk) if e.category != "identify"]
        rejected = set()
        for item in errors:
            index = item.get("index") if isinstance(item, dict) else None
            if isinstance(index, int) and 0 <= index < len(positions):
                rejected.add(positions[index])
        self.say("warn", f"server:errors:{stream.path}", f"ingest rejected {len(errors)} record(s): {json.dumps(errors)[:500]}")
        return rejected

    def _build(self, stream: Stream, chunk: list[Entry]) -> tuple[bytes, Counter[tuple[str, str]]]:
        items = [e.json for e in chunk if e.category != "identify"]
        if stream is LOGS:
            scopes: dict[str | None, list[str]] = {}
            for entry in chunk:
                scopes.setdefault(entry.scope, []).append(entry.json)
            groups = ",".join(f'{{"scope":{json.dumps({"name": name}) if name else SCOPE},"logRecords":[{",".join(records)}]}}'
                              for name, records in scopes.items())
            return f'{{"resourceLogs":[{{"resource":{self.resource},"scopeLogs":[{groups}]}}]}}'.encode("utf-8", "replace"), Counter()
        if stream is SPANS:
            text = f'{{"resourceSpans":[{{"resource":{self.resource},"scopeSpans":[{{"scope":{SCOPE},"spans":[{",".join(items)}]}}]}}]}}'
            return text.encode("utf-8", "replace"), Counter()
        parts = [f'"{"errors" if stream is ERRORS else "batch"}":[{",".join(items)}]']
        identify = [e.json for e in chunk if e.category == "identify"]
        if identify:
            parts.append(f'"identify":[{",".join(identify)}]')
        parts.append(f'"context":{self.context}')
        at = time.time()
        parts.append(f'"sent_at":"{time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(at))}.{int(at * 1000) % 1000:03d}Z"')
        now = time.monotonic()
        with self.lock:
            taken = Counter(self.reports)
            overhead = self.overhead if taken or now >= self.next_overhead else None
            if overhead is not None:
                self.overhead = {}
        if overhead is not None:
            # What the SDK cost its host since the last report, at most once a minute.
            self.next_overhead = now + 60
            report: dict[str, Any] = {"overhead": {k: round(v, 3) for k, v in overhead.items()}}
            if taken:
                report["discarded"] = [{"reason": r, "category": c, "quantity": n} for (r, c), n in taken.items()]
            parts.append('"client_report":' + json.dumps(report, separators=(",", ":")))
        return ("{" + ",".join(parts) + "}").encode("utf-8", "replace"), taken

    def _commit(self, taken: Counter[tuple[str, str]]) -> None:
        with self.lock:
            self.reports.subtract(taken)
            for key in [k for k, n in self.reports.items() if n <= 0]:
                del self.reports[key]

    def _send_report(self, deadline: float) -> None:
        body, taken = self._build(EVENTS, [])
        status, _, _, _ = self._send(EVENTS.path, body, self.gzip, deadline)
        if 200 <= status < 300:
            self._commit(taken)

    def _send(self, path: str, body: bytes, use_gzip: bool, deadline: float) -> tuple[int, Mapping[str, str], bytes, bool]:
        """The answer, and whether the link cut the request short: no answer, a timeout or a reset."""
        limit = min(time.monotonic() + self.request_timeout, deadline)
        headers = {"Content-Type": "application/json", "Authorization": f"Bearer {self.key}", "User-Agent": USER_AGENT}
        self.measure("requests", 1)
        self.measure("bytes_raw", len(body))
        if use_gzip and len(body) > 1024:
            body = gzip.compress(body, 6)
            headers["Content-Encoding"] = "gzip"
        self.measure("bytes_sent", len(body))
        timeout = max(0.05, limit - time.monotonic())
        token = sending.set(True)
        try:
            status, response_headers, raw = self.transport("POST", self.host + path, body, headers, timeout)
            self.say("debug", f"status:{path}:{status}", f"{path} answered {status}")
            return int(status), response_headers or {}, raw or b"", int(status) == 0
        except Exception as error:
            self.say("debug", f"network:{path}", f"{path} failed: {error!r}")
            return 0, {}, b"", isinstance(error, (TimeoutError, *DROPPED))
        finally:
            sending.reset(token)


SCOPE = '{"name":"tasalio-python"}'


def _json(raw: bytes) -> Any:
    try:
        return json.loads(raw) if raw else None
    except ValueError:
        return None


def otlp_value(value: Any) -> dict[str, Any]:
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        return {"intValue": str(value)}
    if isinstance(value, float):
        return {"doubleValue": value}
    if isinstance(value, (list, tuple)):
        return {"arrayValue": {"values": [otlp_value(v) for v in value]}}
    if isinstance(value, dict):
        return {"kvlistValue": {"values": otlp_attributes(value)}}
    return {"stringValue": value if isinstance(value, str) else str(value)}


def otlp_attributes(attributes: Mapping[str, Any]) -> list[dict[str, Any]]:
    return [{"key": k, "value": otlp_value(v)} for k, v in attributes.items() if v is not None]
