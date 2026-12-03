# tasalio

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

`init` also captures uncaught errors (the main thread, threads and asyncio tasks), sends `logging`
records as logs, traces outgoing `urllib`, `http.client`, `requests` and `httpx` calls, and sends what
is queued at exit. One background thread sends batches for sync and async code; it restarts in a
forked child (gunicorn, Celery prefork, uWSGI).

## Django

```python
INSTALLED_APPS = [..., "tasalio.django"]
TASALIO = {"release": "web@1.4.0"}  # optional; TASALIO_* env vars work too
```

The app inits the SDK, puts its middleware first, and gives each request a scope and a SERVER span
named by the URL pattern (`GET /users/<int:pk>/`). Errors carry `request.user.pk`, a login is linked
to the visitor's device, and ORM queries become spans with their literals masked.

## FastAPI and Starlette

```python
from tasalio.fastapi import TasalioMiddleware

tasalio.init()
app = FastAPI()
app.add_middleware(TasalioMiddleware)
```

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
code that queued it. A failed task is reported with mechanism `job`. A beat entry with a
`tasalio_heartbeat` header pings start, then ok or fail.

## Logs

The root logger gets a `tasalio.LoggingHandler` at init. Its records, with their `extra` fields, are
sent as logs on the current trace; `logger.exception(...)` is also sent as an error with mechanism
`logger`. To choose loggers yourself, pass `disabled_integrations=["logging"]` and add the handler.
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

Errors are captured and everything queued is sent before the handler returns.

## Flush and close

`tasalio.flush(timeout_ms)` waits until what is queued is sent and returns `True` when all of it was
accepted. `tasalio.close(timeout_ms)` does the same, then refuses new work; it runs at exit by
itself. `os._exit` skips it, so call `close()` before. The SDK installs no SIGTERM handler: servers
that exit normally on SIGTERM (gunicorn, uvicorn, Celery) run it.

## Check the setup

```sh
TASALIO_KEY=tsl_sk_... python -m tasalio test
```

sends an error, an event, a log and a span, and prints what ingest answered for each.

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
| `send_default_pii` | `False` | Keep auth, cookie and IP headers in request data |
| `redacted_keys` | | Keys filtered besides the built-in password, token, cookie and the like |
| `ignore_errors` | | Exception classes, strings or patterns; matching errors are dropped |
| `before_send`, `before_track`, `before_breadcrumb`, `before_send_log`, `before_send_span` | | Change a record (a dict) or return `None` to drop it |
| `default_integrations` | `True` | `excepthook`, `threading`, `asyncio`, `atexit`, `logging`, `http`, `otel` |
| `disabled_integrations` | | Names from the list above to leave off |
| `trace_propagation_targets` | none | Hosts (strings or patterns) that get `traceparent` and `baggage` on outgoing calls |
| `initial_scope` | | `{"tags": {...}, "context": {...}}` on every record, kept by `reset()` |
| `logger` | the `tasalio` logger | Where the SDK's own warnings go |
| `transport` | urllib | Your own HTTP sender |

## For AI agents

Add this to your `AGENTS.md`:

```markdown
- Errors, events, logs and traces go to Tasalio through the `tasalio` package. It is initialised once
  (Django: the `tasalio.django` app; elsewhere `tasalio.init()` at startup). Use the module functions
  (`tasalio.track`, `tasalio.capture_exception`). Don't put secrets in event properties. Work outside
  a request goes in `tasalio.enter_scope(fn)` so it gets its own user and trace.
```

Python 3.10+. MIT licence.
