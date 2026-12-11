# Changelog

## Unreleased

- A failed APScheduler heartbeat run's error is captured inside the run's unit of work, so it carries the run's trace.

## 0.4.0

### Behaviour

- Spec 1.6.0. `track` stamps the event with the `trace_id` and `span_id` of the unit of work it was made in.
- Outgoing requests: a `traceparent` the app set is kept, never sent twice; a `baggage` the app set keeps its members and gains the `tasalio.*` ones once; urllib3 HTTPS requests are named `https://`. ASGI joins repeated `baggage` and `cookie` headers.
- OTLP: a `403` holds logs and spans for an hour instead of stopping them for good.
- Remote config: each config replaces the last, so a product, `enabled` or a sample rate the server lowered goes back to the code's own value, never above it.
- OpenTelemetry spans pass `before_send_span` and redaction like the SDK's own.
- Each APScheduler run is a unit of work with a fresh trace; `serverless` continues the trace, device and session of the event's `traceparent`, `baggage` and cookies.
- Fixes: the sender thread no longer carries the scope of the request that started it; a worker that drains after every job sends a lone client report at most once a minute; FastAPI's sync exception handlers stay in the thread pool; one exception reaches every client once; exception groups from the `exceptiongroup` backport are followed on 3.10; an APScheduler missed run no longer waits forever; the working directory is read when a frame is made, not at import; exit closes every client within one shutdown deadline; an asyncio task's error is reported in the task's own scope (3.12+); `with_heartbeat` keeps the scope and trace it runs in; an eager Celery task continues its caller's trace and user; the `credential` check passes letters-only `Basic` credentials, and `url_userinfo` covers an empty user and an `@` in the password.

## 0.3.1

### Behaviour

- Spans lose token-like path segments and queries in `url.full`, `http.url`, `url.path` and `http.target`, OpenTelemetry spans from `tasalio.otel` included, after `before_send_span`; `url.query` passes the value patterns. Before, an OpenTelemetry span sent its URLs with only the value patterns applied, so a token in a path reached Tasalio. Spec 1.5.1.

## 0.3.0

### Behaviour

- Heartbeats are addressed by handle, the name the heartbeat has in Tasalio: `tasalio.monitor("nightly-sync")`, `check_in("nightly-sync", "ok", {...})` and `with_heartbeat` send `POST /v1/check-ins` with the secret key. Monitor config (`schedule` or `interval_seconds`, `timezone`, `grace`, `name`) creates the heartbeat when the handle is new and updates it after. `start_heartbeat(handle)` checks in every minute for a worker that runs for good. A run is its own scope, and its start and finish share a run id, a trace and a duration from the monotonic clock. A check-in is retried in order up to three times, nothing more is sent for a handle after a 404, at most 100 wait (the newest is dropped), an exit code is a status, and failure output is the last 10,000 bytes, redacted. A run still open at `close` or a signal is failed. A 32-hex ping token keeps working.
- Breaking: heartbeats are off when the environment is `development`, `dev`, `local`, `test` or `testing`, unless `heartbeats=True` or `TASALIO_HEARTBEATS=1`.
- `heartbeats="all"` (`TASALIO_HEARTBEATS=all`) checks in every Celery beat entry and APScheduler job as well, named after it; it is off in development like the default. A scheduled job that runs more often than once a minute never checks in, with a warning.
- Every string the SDK sends passes the specification's value patterns: private keys, credentials in URLs and query strings, assigned secrets, JWTs, cloud and payment provider keys, `Bearer` and `Basic` credentials, card numbers and IBANs become `[Filtered]` in error messages, source lines, breadcrumbs, properties, traits, tags, context, span names and attributes, log bodies and attributes, and heartbeat output. Redaction runs after the `before_*` hooks and before a string is cut to its limit. New options `redact_values`, `redact_env_values` (on: the values of environment variables whose names are sensitive keys, never `PWD` or `OLDPWD`, and the SDK's own key, are filtered wherever they appear) and `request_headers`; `redacted_keys` takes compiled patterns, and keys are split at acronyms (`AWSSecretKey`). A request header that carries a client IP is sent only with `send_default_pii`, also when `request_headers` names it.
- Breaking: `max_queue_size` is 10,000 by default (was 1,000), with `max_queue_bytes` (16 MiB) beside it. Logs and spans are queued apart, each with its own count, and never push out an event or an error; over the byte cap spans go first, then logs, then events, an error last. `max_batch_size` (1,000) is halved after a timeout or a connection reset, not after a refused connection, and restored by the next accepted request.
- SIGTERM and SIGINT flush within `shutdown_timeout_ms` and then end the process as the signal would have, when the app and its server installed no handler of their own. `handle_signals=False` or `TASALIO_HANDLE_SIGNALS=0` turns it off.
- Transport: a 408 is retried; a 408 or a 503 without `Retry-After` waits at least 10 s, which an explicit `flush` lifts as it does the rest of the local backoff; a batch that got no answer is tried again by the sender rather than within the same flush; a `Retry-After` wait is clamped to one hour; an HTML answer, or a 401 or 403 that is not ingest's own, is a network failure and no longer switches the SDK off, while a redirect stops sending whatever its body; a reused connection that resets, is aborted (Windows' word for it) or breaks before the response is retried once on a new one, on every OS; a request is given up at its deadline however late its thread starts, so `close` keeps its budget while another thread holds the interpreter. Requests carry `sent_at`, and `client_report.overhead` reports what the SDK cost.
- Logs: `log_level` (`info`) and `max_logs_per_second` (1,000) decide what is sent, for the `logging` hook too. The logger's name is the OTLP scope's name instead of a `logger.name` attribute, a level keeps its own name (`warning`, `critical`, `notice`), a mapping logged as the message is sent as JSON with its keys as attributes and an exception as `Type: message` with its stack, and the OTLP limits apply (128 attributes, 2,048-byte values, a 32,768-byte body).
- Errors: at most `max_errors_per_minute` (100) of one kind are sent. An exception that was never raised gets the capture site's stack. Source context comes only from regular files of at most 2 MiB, lines are cut at 256 bytes, and `source_context_lines` sets how many are sent (`0` for none). `event_id` and `timestamp` can be given with a capture or a `track`.
- Celery: a worker sends what is queued after each task that is not run eagerly. A beat entry's `tasalio_heartbeat` header takes a handle, and beat sends the entry's crontab and timezone, or its interval, as the heartbeat's schedule; Check-ins carry the task's duration.
- New: `tasalio.rq.setup()` gives each RQ job a scope and a CONSUMER span on the trace and identity of the code that enqueued it, reports its failure with mechanism `job`, and sends what is queued after each job. `tasalio.apscheduler.setup(scheduler)` checks in the jobs marked with `@tasalio.apscheduler.heartbeat("handle")`, with their trigger as the schedule.
- Django: the names a view gives `sensitive_post_parameters` join the sensitive keys for its request, matched as words, so they are `[Filtered]` in whatever is recorded during it.
- A framework's request object (Django, Flask, Starlette) passed as a property or context value is sent as its method and route, such as `GET /users/{id}`. A Starlette request was sent as its whole ASGI scope before, the client's address included.
- An app wrapped twice by the WSGI or ASGI middleware, or Flask's `init_app` called twice, gives a request one scope and one span instead of two.
- A request from a bot (the specification's user-agent list) gets no span; an error during it is still captured.
- A lone surrogate in a string is sent as U+FFFD, and strings are cut on a code point.
- The machine's host name is never read; `server_name` sends one as `host.name` and `$server_name`.
- A span's duration is measured on the monotonic clock. Django SQL spans replace every literal (strings, numbers, hex, dollar-quoted) and cut the statement at 16 KiB first.
- A capture made inside a `before_*` hook runs no hook, and `flush` called from one returns `False` at once.
- A timestamp no longer allocates 4 KiB, and a repeated error is recognised before its stack is read (1 µs). `benchmarks/bench.py` measures the specification's budgets and CI gates on them.
- The release is also read from `KAMAL_VERSION`, after the other hosting platforms' variables and before CI's.
- Spec 1.5.0.

## 0.2.1

### Behaviour

- An object the SDK does not know, in properties, context, tags or log and span attributes, is sent as its type name, such as `[QuerySet]`. Before, its `repr()` ran the app's code (a QuerySet ran SQL) and sent what it returned, so the request on every `django.request` log record left with its query string and any reset token in it. `Decimal` and `UUID` values go as their text.
- Traits, tags (on the scope or with one capture) and named `set_context` blocks are `[Filtered]` under a sensitive key or one in `redacted_keys`, as properties, breadcrumb data and attributes already were. A span's own `user.id`, `device.id` and `session.id` are kept.
- The release is detected from the variables spec section 23 lists, in its order: `HEROKU_BUILD_COMMIT` and the CI providers' commit variables are read, a GitHub Actions pull request gives its head commit rather than the merge commit, and a variable holding its own name (an unexpanded template) is skipped. `FLY_IMAGE_REF`, which the server refuses, and `K_REVISION` are no longer read.
- A warning about a refused user, device or session id names the value's type instead of calling its `repr()`.
- One deadline covers a whole request to ingest, compressing, DNS and connecting included. Before, `request_timeout_ms` bounded each socket read, so a server answering a byte at a time held the sender far longer.

## 0.2.0

### Behaviour

- Breaking: the key is sent as `Authorization: Bearer <key>` instead of `X-Tasalio-Key`, on every request to ingest; heartbeat pings still carry no key.
- Errors carry only the accept, accept-language, content-length, content-type, host, referer and user-agent request headers. With `send_default_pii` every header is sent, and any whose name holds auth, key, token, secret, signature, cookie or the like is `[Filtered]`. Before, an app's own secret headers (`X-Api-Key`, `X-Shopify-Access-Token`, signature headers) and visitor IPs (`CF-Connecting-IP`) left with every error.
- A request span's `url.path` and an error's request URL carry the route template, else the path with ids, emails and tokens reduced to `*`. Outgoing span and breadcrumb URLs and the referer lose userinfo, query and fragment and are reduced the same way.
- Spec 1.4.0.

## 0.1.0

First release.
