# ai-sse-keepalive-proxy

Small fixed-upstream Go reverse proxy for startup and idle keepalives in AI SSE protocols. It is intentionally protocol-specific rather than a generic arbitrary-SSE transformer.

```text
API gateway -> directed relay -> ai-sse-keepalive-proxy -> directed relay -> AI upstream
```

The API gateway (for example APISIX) remains the sole public and security boundary. It must authenticate, authorize, rate-limit, validate, and sanitize requests before forwarding here. This service has no admin, metrics, discovery, or user-selected proxy target.

## Why a separate proxy

Plain APISIX/Nginx body filters run only when upstream sends body data, so they cannot produce output during upstream silence. OpenResty `body_filter` also disables control APIs and cosockets; timer callbacks cannot write downstream response bytes. A streaming reverse proxy must own the downstream writer to send bytes while the upstream body is idle.

## Behavior

Only exact JSON `POST` requests with explicit boolean `"stream": true` are inspected for SSE keepalive. Exception: Responses-path requests that also carry exact boolean `"background": true` skip the keepalive path entirely and are proxied transparently (no early 200, no synthetic heartbeat) so the standard resume contract's real status, headers, and body reach the client unchanged (see openspec design D7):

| Path | Heartbeat frame | Terminal events |
|---|---|---|
| `/v1/responses`, `/responses`, `/backend-api/codex/responses` | SSE comment `: keepalive` | `response.completed`, `response.failed`, `response.incomplete`, `error` |
| `/v1/chat/completions` | SSE comment `: keepalive` | `[DONE]` or top-level `error` |
| `/v1/messages`, `/antigravity/v1/messages` | Anthropic `ping` | `message_stop` or `error` |

Requests to those same paths with `"stream": false` (or no `stream` key) are proxied with **103 Early Hints heartbeat**: while the upstream stays silent past `IDLE_INTERVAL`, the service emits interim `HTTP/1.1 103 Early Hints` frames, then forwards the final status, headers, and body unchanged. Interim 1xx frames do not commit a final response; HTTP/1.0 downstreams skip them and get plain passthrough. NGINX 1.29.0+ can forward 103 with `early_hints` enabled, but forwarding and timeout behavior must be verified at every hop. In particular, cloudflared 2026.9.3 consumes origin 103 responses: a Cloudflare quick-tunnel canary with 15s hints still returned 524 at about 126s. Do not rely on this heartbeat for long non-streaming requests through Cloudflare Tunnel.

For the three exact Responses JSON `POST` paths only, the proxy decodes a single `Content-Encoding` of `zstd`, `gzip`, `br`, or zlib-wrapped `deflate`. It sends the decoded bytes once, without rewriting JSON or recompressing. The upstream receives an updated length or chunked framing. Multiple, empty or unknown codings, other routes, non-JSON content, WebSockets and requests with declared trailers, recognized body digests or signatures bypass decoding.

The proxy accepts two concurrent decoders. A third gets `503` before dispatch. Both compressed and expanded sizes are limited to 16 MiB for decoded uploads only. Zstd uses a single synchronous decoder with a 16 MiB window limit. There is no disk spool. Corruption returns `400`; crossing a size or window limit returns `413`. A late decoder failure interrupts the upstream upload without sending the final chunk. If the upstream has already rejected the request, its response takes precedence.

Responses JSON inspection holds at most `min(4096, MAX_INSPECT_BODY_BYTES + 1)` plaintext bytes before dispatch, then scans the upload as the transport reads it. Eligibility requires a complete JSON object, not a size or prefix match. Uploads larger than the inspection setting can still receive heartbeats. A response received before inspection completes is relayed immediately without injection. Ambiguous or duplicate control keys, `starting_after`, invalid JSON or UTF-8, and nesting beyond 128 levels disable injection without dropping the request. The capacity limit for decoded uploads is independent of this inspection setting.

Other request body bytes are preserved exactly. Other paths, ineligible Chat/Messages bodies and WebSocket upgrades use Go standard `httputil.ReverseProxy` unchanged — **unless** `WS_PING_INTERVAL` is set above zero, in which case standards-compliant WebSocket upgrades are terminated at the proxy for downstream keepalive (see below).

## WebSocket keepalive

When `WS_PING_INTERVAL > 0`, any RFC 6455 `GET` upgrade (e.g. `GET /v1/responses` with `Upgrade: websocket`) is proxied as two terminated WebSocket legs rather than an opaque tunnel:

- **Upstream-first admission.** The proxy dials the fixed upstream with the client's handshake-relevant headers and subprotocol offers. A non-101 response (auth failure, rate limit, redirect) is forwarded to the client with its real status, headers, and full body — never replaced by a generic 502 or a truncated diagnostic.
- **Terminated legs, streaming relay.** Client↔proxy and proxy↔upstream each negotiate `permessage-deflate` independently (`CompressionContextTakeover`, matching sub2api's own accept/dial behavior). Application messages stream through a bounded 32 KiB buffer preserving type, order, and boundaries; backpressure pauses forwarding rather than buffering whole messages. There is **no proxy-side message size cap** (`SetReadLimit(-1)`); the backend's own read limit stays authoritative.
- **Downstream heartbeat.** A ticker emits a WebSocket `Ping` toward the client whenever recent application output has not already kept that leg active. The Ping waits for the matching Pong — which is exactly what the permanent per-leg reader provides (this is the piece the old sub2api ingress patch lacked). A missed Pong is recorded as an *unconfirmed probe* only; it is never by itself grounds for disconnecting the client. Real transport failure, close frames, or shutdown end the session through the normal error path.
- **Successful upgrades.** The relay forwards end-to-end 101 response headers, including repeated fields. It removes hop-by-hop fields, fields named by `Connection`, and `Content-Length`. Each leg negotiates its own WebSocket handshake. Apply business header policy at the gateway.
- **No new deadlines.** There is no read-idle timeout, no session-lifetime cap and no destination-write timeout added by the relay: forwarding stays backpressured on a stalled peer until the peer resumes, errors, the client cancels, or shutdown closes the session. `WS_HANDSHAKE_TIMEOUT` bounds only connect/header acquisition. Backend admission and business timeouts remain authoritative.

Set `WS_PING_INTERVAL=0` (the default) to keep the legacy opaque `httputil.ReverseProxy` tunnel for WebSocket traffic.

With WS termination enabled, `WS_RESPONSES_KEEPALIVE=true` also sends a downstream text message `{"type":"keepalive"}` after 25 seconds of silence during a recognized Responses turn. This applies only to `/responses`, `/v1/responses` and `/backend-api/codex/responses`. It starts after forwarding `response.create`, skips busy writes and stops on cancellation, terminal events, errors or ambiguous turns. This message carries no response ID, sequence number or progress information. It does not resume an interrupted inference. Disable the flag if a client rejects unknown events.

| Variable | Default | Meaning |
|---|---:|---|
| `WS_PING_INTERVAL` | `0s` | Non-negative Go duration; `0` disables WS termination+keepalive (opaque tunnel). Production candidate `15s`. |
| `WS_RESPONSES_KEEPALIVE` | `false` | Opt in to active-turn application heartbeats on terminated Responses sockets. |
| `WS_PING_TIMEOUT` | `5s` | Positive Go duration; must be less than an enabled `WS_PING_INTERVAL`. Bounds one Ping round-trip, not the AI turn. |
| `WS_HANDSHAKE_TIMEOUT` | `10s` | Positive Go duration bounding upstream connect+header acquisition. |

Responses idle comments are safe between events, including after a complete standalone comment line. They wait if a line is unfinished or an event still has pending fields. The detector inspects up to 64 KiB of `data` per event, including line separators. Comments and subsequent events do not consume that budget. Larger payloads still pass through, but the detector cannot confirm their terminal status. The proxy forwards partial fields immediately, even when this means no heartbeat during a long pause inside an event. If a startup comment precedes an upstream UTF-8 BOM, the proxy consumes that one preamble (at most two pending bytes). Otherwise the BOM would become part of the first field name. Without a startup comment, the original BOM passes through.

If valid SSE body bytes arrive within `HEADER_WAIT`, upstream status, headers, and body pass through. If first SSE body remains silent past threshold, service commits HTTP 200 `text/event-stream` and emits protocol-specific startup frame. Later frames appear only after `IDLE_INTERVAL` of upstream body silence. Responses and Chat heartbeats are SSE comments: they keep the transport active (first byte, idle reads) but event parsers ignore them, so they signal neither model progress nor completion and never create or advance response state; the first Responses business event a client sees is the upstream's real `response.created`. Comments do not reset a client's own application-event timeout. Complete protocol terminal or error events suppress all later synthetic keepalive/error frames, while any trailing upstream bytes still pass through unchanged. Once HTTP 200 is committed, a later upstream `400`/`404`/`409`/`422`/`429` error with a complete identity-encoded JSON body of at most 64 KiB is re-emitted as a protocol-shaped in-band error carrying the upstream `message` (and string `code`/`type` when supported by that protocol; otherwise `http_<status>` for protocols with a code field). Idle heartbeats continue while the error body is being read, and client cancellation closes that read. Other late failures — `401`/`403`, `5xx`, malformed, oversized, incomplete, non-JSON or message-less bodies, compressed or broken streams — use the generic in-band error without upstream details.

If a Responses read fails with a pending line or event, the proxy can still send the generic error when the pending data is empty or contains only JSON whitespace. It ends the line and clears the pending event name first. For non-whitespace data or detection overflow, the proxy aborts the HTTP stream instead. Adding a blank line could otherwise turn truncated input into a successful completion.

All requests use a fixed-upstream transport that ignores environment proxy variables and disables automatic decompression. Eligible streams additionally request identity encoding and return redirects unchanged without contacting their targets; ineligible traffic keeps standard `httputil.ReverseProxy` response behavior.

## Configuration

| Variable | Default | Meaning |
|---|---:|---|
| `UPSTREAM_URL` | required | Fixed plain `http` upstream; userinfo, query, and fragment rejected |
| `LISTEN_ADDR` | `:8080` | Listen address |
| `HEADER_WAIT` | `2s` | Positive Go duration before startup frame |
| `IDLE_INTERVAL` | `15s` | Positive Go duration of upstream body silence between frames (also the non-stream 103 heartbeat interval) |
| `MAX_INSPECT_BODY_BYTES` | `16777216` | Positive Chat/Messages inspection cap. Responses uses it only to bound the startup buffer. |
| `REQUIRE_NO_DEFAULT_ROUTE` | `false` | When true, wait up to 5s for no IPv4 or non-loopback IPv6 default route before listening |

`REQUIRE_NO_DEFAULT_ROUTE=true` is expected in hardened Compose topology where isolated relays provide only directed service edges. Service still requires container/network policy: no public port, read-only filesystem, dropped capabilities, no-new-privileges, fixed upstream, and gateway-only ingress.

## Health

`GET /healthz` returns `200 ok`. Scratch image includes healthcheck mode:

```sh
/ai-sse-keepalive-proxy healthcheck
```

It checks `127.0.0.1` at port from `LISTEN_ADDR` with 2s timeout.

## Container publishing

`Dockerfile` is directly buildable by `docker compose build`. Default-branch pushes publish `ghcr.io/xz-dev/ai-sse-keepalive-proxy:latest` plus an immutable full commit-SHA tag. AI-gateway consumes this repository as a pinned Git submodule and builds the image locally with Compose; it does not depend on the GHCR image.

## Development

Requires Go 1.26, `github.com/coder/websocket`, `github.com/klauspost/compress`, and `github.com/andybalholm/brotli`.

```sh
gofmt -w .
go vet ./...
go test -race ./...
go build ./...
```

The real-SDK Responses heartbeat regression (`test/sdk/`, test-only, pinned dependencies, needs Go and Python 3.11+; CI uses 3.14) builds the proxy and runs in a few seconds:

```sh
python -m pip install -r test/sdk/requirements.txt
python -B -m unittest discover -s test/sdk -v
```
