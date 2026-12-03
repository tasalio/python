<!-- tasalio:header -->
<p align="center">
  <a href="https://tasalio.com" target="_blank">
    <picture>
      <source srcset=".github/readme/logo-white.svg" media="(prefers-color-scheme: dark)" />
      <img src=".github/readme/logo.svg" alt="Tasalio" width="260" />
    </picture>
  </a>
</p>
<p align="center">Your whole product, run from your coding agent.</p>
<p align="center">
  <a href="https://github.com/tasalio/python/actions/workflows/ci.yml"><img src="https://github.com/tasalio/python/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0E9F5B" alt="MIT licence" /></a>
</p>

# What's Tasalio?

Tasalio is error tracking, session replay, logs, traces, product and web analytics, and uptime checks in one place, built for your coding agent to read and act on. Claude Code, Cursor or Codex connects to the [Tasalio MCP server](https://tasalio.com/docs/mcp), reads the errors, sessions, logs, traces and events of the same users, and writes the fix. After the release, Tasalio checks whether the error came back. Hosted in Helsinki, Finland.

<p align="center">
  <img src=".github/readme/errors.png" width="270" alt="An error with the line that broke" />
  <img src=".github/readme/logs.png" width="270" alt="Logs" />
  <img src=".github/readme/traces.png" width="270" alt="Traces" />
  <img src=".github/readme/web-analytics.png" width="270" alt="Web analytics" />
  <img src=".github/readme/overview.png" width="270" alt="A project at a glance" />
</p>

## Official Tasalio SDKs

<p align="center">
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/javascript.svg" height="40" alt="JavaScript" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/next-js.svg" height="40" alt="Next.js" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/node-js.svg" height="40" alt="Node.js" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/tanstack-start.svg" height="40" alt="TanStack Start" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/react-native.svg" height="40" alt="React Native" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/nuxt.svg" height="40" alt="Nuxt" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/sveltekit.svg" height="40" alt="SvelteKit" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/astro.svg" height="40" alt="Astro" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/angular.svg" height="40" alt="Angular" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/react-router.svg" height="40" alt="React Router" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/php.svg" height="40" alt="PHP" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/laravel.svg" height="40" alt="Laravel" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/symfony.svg" height="40" alt="Symfony" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/python.svg" height="40" alt="Python" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/django.svg" height="40" alt="Django" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/fastapi.svg" height="40" alt="FastAPI" /></a>
  <a href="https://github.com/tasalio/ruby"><img src=".github/readme/sdk-pills/ruby.svg" height="40" alt="Ruby" /></a>
  <a href="https://github.com/tasalio/ruby"><img src=".github/readme/sdk-pills/rails.svg" height="40" alt="Rails" /></a>
  <a href="https://github.com/tasalio/go"><img src=".github/readme/sdk-pills/go.svg" height="40" alt="Go" /></a>
  <a href="https://github.com/tasalio/rust"><img src=".github/readme/sdk-pills/rust.svg" height="40" alt="Rust" /></a>
  <a href="https://github.com/tasalio/flutter"><img src=".github/readme/sdk-pills/flutter.svg" height="40" alt="Flutter" /></a>
  <a href="https://github.com/tasalio/cli"><img src=".github/readme/sdk-pills/cli.svg" height="40" alt="CLI" /></a>
  <a href="https://github.com/tasalio/agent"><img src=".github/readme/sdk-pills/coding-agents.svg" height="40" alt="Coding agents" /></a>
</p>

# Official Tasalio SDK for Python
<!-- /tasalio:header -->

Errors, events, logs, traces and heartbeats from Python services, sent to [Tasalio](https://tasalio.com).

```sh
pip install tasalio            # the core has no dependencies
pip install "tasalio[django]"  # or fastapi, flask, celery, otel
```

```python
import tasalio

tasalio.init(key="tsl_sk_...")  # or TASALIO_KEY

tasalio.track("signed_up", {"plan": "pro"})
try:
    charge()
except PaymentError as error:
    tasalio.capture_exception(error)
```

Use the secret key (`tsl_sk_`). With the public key (`tsl_pk_`) only events and errors are sent, and
logs and traces stay off. Without a key the SDK logs one error and does nothing.

`init` also captures uncaught errors (the main thread, threads, asyncio and uvloop tasks, exceptions
raised in `__del__`), sends `logging` records as logs, traces outgoing `urllib`, `http.client`,
`requests` and `httpx` calls, and sends what is queued at exit. A thread or `ThreadPoolExecutor` job
started inside a request gets a copy of the request's scope, so what it sets never leaks into other
requests. One background thread sends batches over one kept-alive connection for sync and async code;
it starts again in a forked child (gunicorn with `--preload` and gevent workers, Celery prefork,
uWSGI). Under uWSGI, start it with `--enable-threads`; the SDK warns when threads are off.

## Django

```python
INSTALLED_APPS = [..., "tasalio.django"]
TASALIO = {"release": "web@1.4.0"}  # optional; TASALIO_* env vars work too
```

The app inits the SDK, puts its middleware first, and gives each request a scope and a SERVER span
named by the URL pattern (`GET /users/<int:pk>/`). Errors and spans carry `request.user.pk` once the
request has loaded the user (the SDK never loads it itself, so it adds no query), a login is linked to
the visitor's device, and ORM queries become spans with their literals masked. Streaming responses end
their span when the stream closes. `python manage.py tasalio_test` checks the setup.

## FastAPI and Starlette

```python
from tasalio.fastapi import TasalioMiddleware

tasalio.init()
app = FastAPI()
app.add_middleware(TasalioMiddleware)
```

An exception that an exception handler turns into a 5xx answer, `HTTPException(500)` included, is
reported as well; 4xx answers are not errors. Websocket and lifespan errors are reported too.

## Flask

```python
from tasalio.flask import Tasalio

tasalio.init()
app = Flask(__name__)
Tasalio(app)  # or Tasalio().init_app(app)
```

## Any WSGI or ASGI app

```python
from tasalio.wsgi import TasalioMiddleware  # or tasalio.asgi
application = TasalioMiddleware(application)
```

Every request gets its own scope: user, tags and breadcrumbs set in a handler stay with that request.
The middleware reads `traceparent` and `baggage` (`tasalio.device_id`, `tasalio.session_id`), then the
`tsl_did` and `tsl_ses` cookies, so a visitor's device and session from the browser SDK reach your
server's errors and events. An exception is reported unhandled with mechanism `framework`; a 5xx
answer marks the span as an error, a 4xx does not.

## Celery

```python
import tasalio, tasalio.celery

tasalio.init()
tasalio.celery.setup()

app.conf.beat_schedule = {
    "rebuild-index": {
        "task": "search.rebuild", "schedule": 3600,
        "options": {"headers": {"tasalio_heartbeat": "<token>"}},
    },
}
```

Each task runs in its own scope with a CONSUMER span, continuing the trace, device and user of the
code that queued it. A failed task is reported with mechanism `job`, unless the task lists the
exception in `throws`. A beat entry with a `tasalio_heartbeat` header pings start, then ok or fail.
Each worker child sends what it queued when it exits, `max_tasks_per_child` included.

## Logs

Every logger's records at INFO and above, with their `extra` fields, are sent as logs on the current
trace, whatever handlers `dictConfig` sets up and including loggers with `propagate = False`. A
logger still needs its level to let a record through (the root logger's default is WARNING).
`logger.exception(...)` is also sent as an error with mechanism `logger`. To choose loggers yourself,
pass `disabled_integrations=["logging"]` and add a `tasalio.LoggingHandler`.
`tasalio.logger.info("paid", {"order": 7})` logs without the `logging` module. For loguru:
`import tasalio.loguru` and `logger.add(tasalio.loguru.sink)`.

## Users and events

```python
tasalio.identify("42", set={"plan": "pro"}, set_once={"first_seen": "2026-12-03"})
tasalio.track("invoice_paid", {"amount": 120})
tasalio.set_tag("region", "eu")
tasalio.reset()  # on logout: forgets the user, keeps the device
```

Outside a request, `tasalio.with_scope(fn)` runs `fn` (sync or async) in a copy of the current scope,
and `tasalio.enter_scope(fn)` in a fresh scope and trace, for one unit of work such as a queue
message. `tasalio.start_span("rebuild", fn)` traces a block; it also works as a `with` block.

## Heartbeats

```python
@tasalio.monitor("<token>")
def rebuild_index(): ...

with tasalio.monitor("<token>"):
    rebuild_index()
```

`monitor` pings start, then ok, or fail with the error; `sys.exit(3)` reports exit code 3. It works on
async functions too. `tasalio.check_in(token, "ok")` sends one signal yourself. Pings never raise.

## OpenTelemetry

```python
import tasalio, tasalio.otel

tasalio.init()
tasalio.otel.setup()  # pip install "tasalio[otel]" opentelemetry-instrumentation-psycopg ...
```

`setup` sends the OpenTelemetry SDK's spans to Tasalio with the request's user, device and session
on them, and turns on every OpenTelemetry instrumentation package installed. Tasalio's own request
and HTTP spans step aside so nothing is traced twice. For LLM calls, install the GenAI
instrumentations (for example `opentelemetry-instrumentation-openai-v2`) rather than wrapping the
clients yourself.

## Serverless

```python
@tasalio.serverless
def handler(event, context): ...
```

Each call runs in a fresh scope, errors are captured, and everything queued is sent before the handler
returns (async handlers flush off the event loop). Work that ends with `os._exit` or in a
`multiprocessing` child or an RQ job: call `tasalio.flush()` at its end.

## Flush and close

`tasalio.flush(timeout_ms)` waits until what is queued is sent and returns `True` when all of it was
accepted. `tasalio.close(timeout_ms)` does the same, then refuses new work; it runs at exit by
itself. `os._exit` skips it, so call `close()` before. The SDK installs no SIGTERM handler: servers
that exit normally on SIGTERM (gunicorn, uvicorn, Celery) run it.

## Check the setup

```sh
TASALIO_KEY=tsl_sk_... python -m tasalio test
```

sends an error, an event, a log and a span, and prints what ingest answered for each. Django has the
same as `python manage.py tasalio_test`. With `debug=True` (or `TASALIO_DEBUG=1`) the SDK logs every
drop, hold, retry and answer from ingest to the `tasalio` logger.

## Networks

The SDK sends with the standard library only. It uses `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` from
the environment. For a corporate or self-signed CA, set `ca_certs="/path/ca.pem"`, or
`SSL_CERT_FILE` or `REQUESTS_CA_BUNDLE`; otherwise the system's certificates are used (the Windows
certificate store on Windows). If ingest is down, slow, rate limiting or answering garbage, your app
does not wait: records stay queued (at most `max_queue_size`), retries back off, and a `flush` or
`close` never waits longer than its timeout.

## Overhead

Measured with `python benchmarks/bench.py` (Python 3.12, an arm64 Mac, in
Docker):

| | |
|---|---|
| `track` in the calling thread | 6 µs |
| `logger.info` in the calling thread | 5 µs |
| `capture_exception` in the calling thread | 40 µs |
| CPU per record on the send path (JSON and gzip) | 1.4 µs |
| Memory of a full queue (1000 events) | 380 KiB |
| Latency added to a request by the WSGI or ASGI middleware | 15 µs |

## Options

Every option has a default; `TASALIO_KEY`, `TASALIO_HOST`, `TASALIO_ENABLED`, `TASALIO_DEBUG`,
`TASALIO_RELEASE`, `TASALIO_ENVIRONMENT`, `TASALIO_SERVICE` and `TASALIO_TRACES_SAMPLE_RATE` fill
what the code leaves out. Code wins over the environment.

| Option | Default | |
|---|---|---|
| `key` | `TASALIO_KEY` | `tsl_sk_` secret key |
| `host` | `https://in.tasalio.com` | Ingest address |
| `enabled` | `True` | `False` sends nothing |
| `debug` | `False` | Log what the SDK does |
| `release` | git SHA from the platform's env var | |
| `environment` | `production` | |
| `service` | `OTEL_SERVICE_NAME`, else the working directory's name | `service.name` on logs and spans |
| `errors`, `events`, `logs`, `traces` | `True` | Turn a product off |
| `error_sample_rate`, `event_sample_rate`, `traces_sample_rate` | `1.0` | 0 to 1 |
| `flush_at`, `flush_interval_ms` | `100`, `5000` | Batch size and interval |
| `max_queue_size` | `1000` | Records kept while the host is down; the oldest go first |
| `request_timeout_ms`, `shutdown_timeout_ms` | `10000`, `2000` | |
| `ca_certs` | `SSL_CERT_FILE`, then `REQUESTS_CA_BUNDLE` | A CA bundle file or directory for ingest's certificate |
| `send_default_pii` | `False` | Keep auth, cookie and IP headers in request data |
| `redacted_keys` | | Keys filtered besides the built-in password, token, cookie and the like |
| `ignore_errors` | | Exception classes, strings or patterns; matching errors are dropped |
| `before_send`, `before_track`, `before_breadcrumb`, `before_send_log`, `before_send_span` | | Change a record (a dict) or return `None` to drop it |
| `default_integrations` | `True` | `excepthook`, `threading`, `asyncio`, `unraisable`, `atexit`, `logging`, `http`, `otel` |
| `disabled_integrations` | | Names from the list above to leave off |
| `trace_propagation_targets` | none | Hosts (strings or patterns) that get `traceparent` and `baggage` on outgoing calls |
| `initial_scope` | | `{"tags": {...}, "context": {...}}` on every record, kept by `reset()` |
| `logger` | the `tasalio` logger | Where the SDK's own warnings go |
| `transport` | `http.client`, kept alive | Your own sender: `(method, url, body, headers, timeout) -> (status, headers, body)` |

## For AI agents

Add this to your `AGENTS.md`:

```markdown
- Errors, events, logs and traces go to Tasalio through the `tasalio` package. It is initialised once
  (Django: the `tasalio.django` app; elsewhere `tasalio.init()` at startup). Use the module functions
  (`tasalio.track`, `tasalio.capture_exception`). Don't put secrets in event properties. Work outside
  a request goes in `tasalio.enter_scope(fn)` so it gets its own user and trace.
```

## Support and stability

- CPython 3.10 to 3.15, on Linux, macOS and Windows. A Python version is supported while it gets
  upstream security fixes, and 3.10 for as long as the main frameworks support it.
- Django 4.2 and later, Flask 2.3 and later, Starlette 0.27 (FastAPI 0.100) and later, Celery 5.3 and
  later. CI tests the oldest and the newest of each.
- Semantic versioning from 1.0. Until then a minor release may change the public API, and the
  changelog says how. The public API is what `tasalio.__all__`, the framework modules and this README
  name; everything else, and every name starting with `_`, is internal.

MIT licence.

<!-- tasalio:footer -->
# Resources

- [Documentation](https://tasalio.com/docs)
- [Connect your coding agent](https://tasalio.com/docs/mcp)
- [The wire format](https://tasalio.com/api.md)
- [How every Tasalio SDK behaves](https://github.com/tasalio/spec)
- [Changelog](CHANGELOG.md)
- [Bug tracker](https://github.com/tasalio/python/issues)
<!-- /tasalio:footer -->
