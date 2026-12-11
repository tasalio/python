<!-- tasalio:header -->
<p align="center">
  <a href="https://tasalio.com" target="_blank">
    <picture>
      <source srcset="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logo-white.svg" media="(prefers-color-scheme: dark)" />
      <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logo.svg" alt="Tasalio" width="260" />
    </picture>
  </a>
</p>
<p align="center">Your whole product, run from your coding agent.</p>
<p align="center">
  <a href="https://github.com/tasalio/python/actions/workflows/ci.yml"><img src="https://github.com/tasalio/python/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="https://github.com/tasalio/python/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-0E9F5B" alt="MIT licence" /></a>
</p>

# What's Tasalio?

Tasalio is error tracking, session replay, logs, traces, product and web analytics, and uptime checks in one place, built for your coding agent to read and act on. Claude Code, Cursor or Codex connects to the [Tasalio MCP server](https://tasalio.com/docs/mcp), reads the errors, sessions, logs, traces and events of the same users, and writes the fix. After the release, Tasalio checks whether the error came back. Hosted in Gravelines, France.

<p align="center">
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/errors.png" width="270" alt="An error with the line that broke" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logs.png" width="270" alt="Logs" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/traces.png" width="270" alt="Traces" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/web-analytics.png" width="270" alt="Web analytics" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/overview.png" width="270" alt="A project at a glance" />
</p>

## Official Tasalio SDKs

- [JavaScript](https://github.com/tasalio/js): browser, React, Vue, Angular, Node.js, Next.js, Nuxt, SvelteKit, Astro, TanStack Start, React Router, Bun, Deno, Cloudflare Workers
- [React Native and Expo](https://github.com/tasalio/js/tree/main/packages/react-native): iOS, Android and the web
- [PHP](https://github.com/tasalio/php): Laravel, Symfony, plain PHP
- [Python](https://github.com/tasalio/python): Django, FastAPI, Flask, Celery
- [Ruby](https://github.com/tasalio/ruby): Rails, Sidekiq, Sinatra
- [Go](https://github.com/tasalio/go): net/http, Chi, Gin, Echo, Fiber
- [Rust](https://github.com/tasalio/rust): Axum, Actix, tower, tracing
- [Flutter](https://github.com/tasalio/flutter): iOS, Android, web and desktop
- [CLI and bundler plugins](https://github.com/tasalio/cli): Vite, webpack, Rollup, esbuild, Rspack, Turbopack, Metro
- [Coding agents](https://github.com/tasalio/agent): Claude Code, Cursor, Codex

# Official Tasalio SDK for Python
<!-- /tasalio:header -->

Errors, events, logs, traces and heartbeats from Python services, sent to [Tasalio](https://tasalio.com).

```sh
pip install tasalio            # the core has no dependencies
pip install "tasalio[django]"  # or fastapi, flask, celery, rq, apscheduler, otel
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
request has loaded the user (the SDK never loads it itself, so it adds no query, in async views
too), a login is linked to the visitor's device, and ORM queries become spans with their literals
masked. The names a view gives `sensitive_post_parameters` join the sensitive keys for its request,
matched as words like the rest, so `maiden_name` also filters `mothersMaidenName`. Streaming
responses end their span when the stream closes. `python manage.py tasalio_test` checks the setup.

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
Wrapping an app twice still gives a request one scope and one span, and a request body is never read.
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
        "task": "search.rebuild", "schedule": crontab(minute=0, hour=3),
        "options": {"headers": {"tasalio_heartbeat": "rebuild-index"}},
    },
}
```

Each task runs in its own scope with a CONSUMER span, continuing the trace, device and user of the
code that queued it. A failed task is reported with mechanism `job`, unless the task lists the
exception in `throws`. A worker sends what it queued after each task.

A beat entry with a `tasalio_heartbeat` header, a handle or a ping token, checks in start, then ok
or fail. Beat sends the entry's crontab (with the app's timezone) or interval along, which creates
the heartbeat and keeps its schedule up to date. With `heartbeats="all"` (`TASALIO_HEARTBEATS=all`)
every beat entry checks in, named after the entry. An entry that runs more often than once a minute
never checks in, with a warning.

## RQ

```python
import tasalio, tasalio.rq

tasalio.init()
tasalio.rq.setup()  # in the app that enqueues and in the worker
```

Each job runs in its own scope with a CONSUMER span, continuing the trace, device and user of the
code that enqueued it. A failed job is reported with mechanism `job`, and the worker sends what it
queued after each job.

## APScheduler

```python
import tasalio, tasalio.apscheduler

tasalio.apscheduler.setup(scheduler)

@tasalio.apscheduler.heartbeat("nightly-sync")
def nightly_sync(): ...
```

A job whose function is marked checks in start, then ok, or fail with the error, which is also
reported with mechanism `job`. Its cron or interval trigger is sent as the heartbeat's schedule.
With `heartbeats="all"` (`TASALIO_HEARTBEATS=all`) every cron or interval job checks in, named after
the job. A job that runs more often than once a minute never checks in, with a warning.
Each run is a unit of work of its own, with a fresh trace.

## Logs

Every logger's records at `log_level` (`info`) and above, with their `extra` fields, are sent as logs
on the current trace under the logger's name, whatever handlers `dictConfig` sets up and including
loggers with `propagate = False`. A logger still needs its level to let a record through (the root
logger's default is WARNING). Over `max_logs_per_second` the rest are dropped and counted.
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
@tasalio.monitor("nightly-sync", schedule="0 3 * * *", timezone="Europe/Amsterdam", grace=10)
def nightly_sync(): ...

with tasalio.monitor("rebuild-index"):
    rebuild_index()

beat = tasalio.start_heartbeat("mail-worker")  # ok now and every minute until beat.stop() or close()
```

A heartbeat is addressed by its handle, the name it has in Tasalio. `monitor` checks in start, then
ok, or fail with the error as `Type: message`; `sys.exit(3)` reports exit code 3. It works on async
functions too, and the run is its own scope, so its errors and logs link to it. The keyword
arguments (`name`, `schedule` or `interval_seconds`, `timezone`, `grace` in minutes) create the
heartbeat when the handle is new and update it after; without them an unknown handle is logged once
and left alone. `tasalio.check_in("nightly-sync", "ok", {"duration_ms": 5200, "output": "..."})`
sends one check-in yourself, and takes an exit code as its status. `start_heartbeat` is for a worker
that runs for good; `beat.tick()` sends one now.

Check-ins never raise and never make the job wait: they are queued in order, retried up to three
times, and sent in the background and at `flush`, `close` and exit. A run still open at `close` or a
signal is failed. In a `development`, `local` or `test` environment heartbeats are off unless
`heartbeats=True`; `heartbeats="all"` is off there too. A handle of 32 hex characters is taken as a
heartbeat's ping token.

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

Each call runs in a fresh scope that continues the trace, device and session of the event's `traceparent`,
`baggage` and cookies (API Gateway, function URL and load balancer events), errors are captured, and everything queued is sent before the handler
returns (async handlers flush off the event loop). Work that ends with `os._exit` or in a
`multiprocessing` child: call `tasalio.flush()` at its end.

## Flush and close

`tasalio.flush(timeout_ms)` waits until what is queued is sent and returns `True` when all of it was
accepted. `tasalio.close(timeout_ms)` does the same, then refuses new work; it runs at exit by
itself. `os._exit` skips it, so call `close()` before. On SIGTERM or SIGINT with no handler of the
app's or its server's, the SDK flushes within `shutdown_timeout_ms` and lets the signal end the
process as it would have; `handle_signals=False` leaves signals alone.

## Check the setup

```sh
TASALIO_KEY=tsl_sk_... python -m tasalio test
```

sends an error, an event, a log and a span, and prints what ingest answered for each. Django has the
same as `python manage.py tasalio_test`. It exits 1 when one was refused or not sent, or when Tasalio
is switched off or has no key, and says which. A signal switched off, by you (`logs=False`) or in the
project's settings, is printed as off and does not fail it. With `debug=True` (or `TASALIO_DEBUG=1`)
the SDK logs every drop, hold, retry and answer from ingest to the `tasalio` logger.

## Networks

The SDK sends with the standard library only. It uses `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` from
the environment. For a corporate or self-signed CA, set `ca_certs="/path/ca.pem"`, or
`SSL_CERT_FILE` or `REQUESTS_CA_BUNDLE`; otherwise the system's certificates are used (the Windows
certificate store on Windows). If ingest is down, slow, rate limiting or answering garbage, your app
does not wait: records stay queued (at most `max_queue_size` and `max_queue_bytes`; spans go first,
then logs, then events, errors last), retries back off, and a `flush` or `close` never waits longer
than its timeout. An HTML answer, such as a captive portal's or a proxy's sign-in page, is treated
as the network failing, never as ingest's.

## What is never sent

Values under a sensitive key (password, token, secret, cookie and the like, or one in
`redacted_keys`) are sent as `[Filtered]`. So is anything shaped like a secret inside any string:
private keys, credentials in URLs and query strings, `password=...` assignments, JWTs, cloud and
payment provider keys, `Bearer` and `Basic` credentials, card numbers and IBANs. That covers
properties, context, tags, traits, breadcrumbs, error messages, source lines, log bodies, span
names, attributes and heartbeat output, and it runs after your `before_*` hooks, so a hook cannot
put a secret back. The secret key itself, the strings in `redact_values`, and the values of
environment variables whose names look secret are filtered wherever they appear. SQL in spans has
its literals replaced. Request bodies are never read.

## Overhead

Measured in CI with `python benchmarks/bench.py` against the budgets of the SDK specification; a
pull request fails when a counter passes its budget or grows 10%, or a timing doubles. On Python
3.12, an arm64 Mac, in Docker:

| | | Budget |
|---|---|---|
| `track` in the calling thread | 8.2 µs | 10 µs |
| Allocated by one `track` | 1232 B | 4096 B |
| `track` while ingest hangs | 9.3 µs |  |
| `logger.info` in the calling thread | 6.1 µs |  |
| `capture_exception`, the first of its kind | 28.3 µs | 100 µs |
| `capture_exception`, deduplicated | 1.1 µs | 5 µs |
| Added to a WSGI request, p50 | 18.7 µs | 20 µs |
| Added to a WSGI request, p99 | 87.6 µs | 100 µs |
| Allocated per WSGI request | 5265 B | 8192 B |
| Added to an ASGI request, p50 | 18.7 µs | 20 µs |
| Added to an ASGI request, p99 | 51.5 µs | 100 µs |
| Allocated per ASGI request | 5010 B | 8192 B |
| CPU per record on the send path (JSON and gzip) | 1.4 µs | 5 µs |
| Memory of a queue of 1,000 records of 1 KiB | 1131 KiB | 2048 KiB |
| Requests to send 1,000 events | 2  |  |
| Connections opened over 5 flushes | 1  |  |

## Options

Every option has a default; `TASALIO_KEY`, `TASALIO_HOST`, `TASALIO_ENABLED`, `TASALIO_DEBUG`,
`TASALIO_RELEASE`, `TASALIO_ENVIRONMENT`, `TASALIO_SERVICE`, `TASALIO_TRACES_SAMPLE_RATE`,
`TASALIO_LOG_LEVEL`, `TASALIO_MAX_LOGS_PER_SECOND`, `TASALIO_HANDLE_SIGNALS` and `TASALIO_HEARTBEATS`
fill what the code leaves out. Code wins over the environment.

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
| `max_queue_size`, `max_queue_bytes` | `10000`, 16 MiB | Records kept while the host is down; the oldest go first. Logs and spans each have their own count and never push out an event or an error |
| `max_batch_size` | `1000` | Records in one request; halved after a timeout or a reset |
| `request_timeout_ms`, `shutdown_timeout_ms` | `10000`, `2000` | |
| `handle_signals` | `True` | Flush on SIGTERM and SIGINT when nothing else handles them |
| `server_name` | | Sent as `host.name` and `$server_name`; the machine's host name is never read |
| `log_level` | `info` | The lowest level sent: `trace`, `debug`, `info`, `warn`, `error`, `fatal` or `off` |
| `max_logs_per_second` | `1000` | Logs over this rate are dropped and counted; `0` for no limit |
| `max_errors_per_minute` | `100` | Errors of one kind sent in a minute |
| `source_context_lines` | `5` | Source lines sent around each frame; `0` for none |
| `heartbeats` | off in development, else on | `"all"` also checks in every scheduled job of Celery beat and APScheduler |
| `ca_certs` | `SSL_CERT_FILE`, then `REQUESTS_CA_BUNDLE` | A CA bundle file or directory for ingest's certificate |
| `send_default_pii` | `False` | Send every request header, not only accept, accept-language, content-length, content-type, host, referer and user-agent; values of auth, key, token, cookie and similar headers stay `[Filtered]` |
| `redacted_keys` | | Keys (words or patterns) filtered besides the built-in password, token, cookie and the like |
| `redact_values` | | Strings filtered wherever they appear |
| `redact_env_values` | `True` | Filter the values of environment variables whose names are sensitive keys, never `PWD` or `OLDPWD` |
| `request_headers` | | Request headers sent with errors besides the default ones |
| `ignore_errors` | | Exception classes, strings or patterns; matching errors are dropped |
| `before_send`, `before_track`, `before_breadcrumb`, `before_send_log`, `before_send_span` | | Change a record (a dict) or return `None` to drop it |
| `default_integrations` | `True` | `excepthook`, `threading`, `asyncio`, `unraisable`, `atexit`, `signals`, `logging`, `http`, `otel` |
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
- [Changelog](https://github.com/tasalio/python/blob/main/CHANGELOG.md)
- [Bug tracker](https://github.com/tasalio/python/issues)
<!-- /tasalio:footer -->
