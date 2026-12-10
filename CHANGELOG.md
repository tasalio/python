# Changelog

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
