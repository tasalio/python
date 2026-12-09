# Changelog

## 0.2.0

### Behaviour

- The key goes as `Authorization: Bearer <key>` on every request to ingest, `/v1/config` included. `X-Tasalio-Key` is gone; heartbeat pings still carry no key.
- Errors carry only the accept, accept-language, content-length, content-type, host, referer and user-agent request headers. With `send_default_pii` every header is sent, and any whose name holds auth, key, token, secret, signature, cookie or the like is `[Filtered]`. Before, an app's own secret headers (`X-Api-Key`, `X-Shopify-Access-Token`, signature headers) and visitor IPs (`CF-Connecting-IP`) left with every error.
- A request span's `url.path` and an error's request URL carry the route template, else the path with ids, emails and tokens reduced to `*`. Outgoing span and breadcrumb URLs and the referer lose userinfo, query and fragment and are reduced the same way.
- Spec 1.4.0.

## 0.1.0

First release.
