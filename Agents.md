# Agents.md — nHttp

## Intent

`nhttp` is the **one shared HTTP transport** for the nTeligence Rust stack: nDB,
nVDB, nGateway, nPM-wrapped daemons, and the bundled runner. Every service that
speaks HTTP speaks it through this crate, so behaviour (auth, limits, timeouts,
shutdown, metrics) is identical everywhere and is only ever fixed once.

Option B2, chosen over axum: bare `tokio` + `hyper` 1.x, hand-rolled router,
hand-rolled body limits. Rationale lives in
`documentation/Workshop/archive/plan_rust-service-transport-and-nhttp.md` (storage). The
short version: a handful of well-understood hundred lines beats a middleware
stack whose failure modes we do not own, and the crate must survive 10 years of
dependency churn.

**Hard constraint:** no `axum`, no `tower`. Adding either defeats the reason
this crate exists.

`nhttp` is part of **The Machine** — the personal lab that precedes the
open-source **n000b.org** platform, which is where the `n` prefix comes from.

## Layout

```
src/lib.rs        re-exports: ServerConfig, Router, Handler/StreamHandler, Request,
                  StreamRequest, IncomingBody, BodyError, Response, Metrics, Server,
                  BoundServer, ServerError, spawn_blocking,
                  Method/StatusCode/HeaderMap/Bytes
src/config.rs     ServerConfig + validation (fail at bind, never at request time)
src/router.rs     pattern compilation (static | :param | *wildcard tail),
                  static-before-param-before-wildcard matching
src/request.rs    Request + StreamRequest/IncomingBody (live body) + query decoding
                  (+ and %XX); path params stay raw
src/response.rs   Response constructors, ResBody (Full | Stream), stream/sse, SseEvent
src/metrics.rs    lock-free counters + JSON snapshot
src/server.rs     accept loop, gates (semaphore, 503 writer, TimedIo, auth,
                  body limits), route-kind dispatch, graceful drain, nlogger wiring
tests/concurrency_gates.rs   real-TCP gates + wire contract
examples/http_concurrency_stress.rs   CLI stress client (Phase 2: live daemons)
```

## Contract (do not regress)

1. **Handler ergonomics.** `Handler<S>` is blanket-implemented for
   `Fn(S, Request) -> Future<Output = Response>`. Handlers are plain closures;
   never require callers to name a boxed future. State is `Clone + Send + Sync`.
2. **Routing.** Patterns compile to `Static | Param | Wildcard` segments
   (`:name`, `*name`). A wildcard is valid only as the final segment and must
   have a name — both are asserted at registration, never tolerated at request
   time. Among fitting routes, the one whose score vector (static = 2, param = 1,
   wildcard = 0) is greater left-to-right wins, so `/v1/files/gc` >
   `/v1/files/:bucket` > `/v1/files/*path`. A wildcard consumes one or more raw
   segments joined with `/`; it never matches zero. Unmatched method/path → `404`
   (no `HEAD`→`GET` mapping).
3. **Raw paths.** `Request::path`, `param()` and the wildcard tail are raw;
   percent-decoding is the caller's business. `query_param()` decodes, and it is
   the only decoding path.
4. **Auth before body.** The bearer check runs on the head only; an unauthorised
   body is never read — for buffered and streaming routes alike. Comparison is
   constant-time over the token bytes (length first — the algorithm cannot hide
   length).
5. **Route kind decides body handling.** `get/post/put/patch/delete/route` keep
   the v0.1.0 contract: the body is fully read, bounded by `max_body_bytes`
   (`413`) and `read_timeout` (`408`/`400`), before the handler runs. A route
   registered with `route_stream`/`post_stream`/`put_stream` receives
   `StreamRequest { body: IncomingBody }` unread: no RAM buffering, no
   `max_body_bytes`, no server-side read timeout — the handler owns the cap and
   answers `413` itself. Lookup happens before any read, so an unrouted path
   still reads first (`413` keeps its precedence over `404`).
6. **Fail fast.** Invalid config (zero connections, zero body cap, empty token,
   zero timeouts) fails at `Server::bind`; invalid route patterns panic at
   registration. Handlers return `Response`; internal impossibilities panic
   rather than degrade.
7. **Boundary tolerance leaves a trace.** Accept errors on
   `ConnectionAborted`/`Interrupted` are logged and the loop continues; anything
   else kills the server. A rejected connection increments `rejected_503` and is
   logged. A dropped 503 writer (all 256 slots busy) is the count already
   recorded — closing is the answer under a flood.

## Streaming (v0.2.0)

Two independent directions, both zero-dependency:

- **Response body:** `Response::stream(status, content_type, rx)` takes a
  `tokio::sync::mpsc::Receiver<Bytes>`; each `Bytes` becomes one DATA frame and
  a full channel is the producer's backpressure, not a stalled connection. It
  exists in the default build. `Response::sse(rx)` (only with the `sse` feature)
  is now exactly `stream(200, "text/event-stream", rx)` plus `Cache-Control:
  no-cache` and `X-Accel-Buffering: no`.
- **Request body:** `router.route_stream(method, pattern, handler)`,
  `post_stream`, `put_stream` deliver `StreamRequest`, whose `body: IncomingBody`
  exposes `next_chunk() -> Result<Option<Bytes>, BodyError>` (DATA frames only;
  trailers are skipped; `Ok(None)` is EOF) and `size_hint()`. `StreamRequest`
  carries the same `header`/`param`/`query_param`/`query_params` helpers as
  `Request`. The server hands the body over unread — the handler enforces its own
  cap (e.g. 2 GiB to disk) and returns `413` itself.

Buffered routes are untouched: same `Request { body: Bytes }`, same
`max_body_bytes` / `read_timeout` gates. Route priority is unaffected by kind —
one table, one score, so a static buffered route still beats a wildcard streaming
route.

## The four gates (tests/concurrency_gates.rs)

| Gate | Proof |
|---|---|
| 1 idle starvation | 100 idle keep-alive sockets + 20 clients × 50 requests → 0 × 503, p99 < 5 ms |
| 2 burst | `max_connections = 32`, 200 simultaneous → clean `503`, `active_connections` back to 0, next request `200` |
| 3 slow-loris | 15 partial-header sockets + stalled body, `read_timeout = 250 ms` → all reaped (EOF / `408`), healthy clients unaffected |
| 4 shutdown | 20 idle sockets + 150 ms in-flight handler → handler gets `200`, server exits |

Measured on Badkid (debug build): gate 1 p99 ≈ 1.0 ms for 1000 requests; gate 2
168 × 503 of 200 connections; gate 4 drain ≈ 108 ms.

## Verified hyper nuance (2026-11-27)

`hyper::server::conn::http1::Builder::header_read_timeout` **does** cover the
idle gap between keep-alive requests, not only a head in progress. Proven by
`hyper_header_timeout_also_covers_the_idle_gap`: with `read_timeout = 200 ms`
and `idle_timeout = 30 s`, the socket was reaped at ~212 ms.

Consequence: **effective idle timeout = min(read_timeout, idle_timeout)**. Both
default to 30 s, so this is invisible by default. A service that wants a longer
idle window than `read_timeout` must raise `read_timeout` too.

A custom `AsyncRead`/`AsyncWrite` wrapper (`TimedIo` in `server.rs`) is still
required, for two reasons the header timer cannot cover:

- `idle_timeout < read_timeout` must close the socket earlier than hyper's
  header budget;
- `write_timeout` needs an independent bound (hyper has no write timer).

`TimedIo` arms a `Sleep` per read/write *operation* (not per poll) and fires
`io::ErrorKind::TimedOut` when no byte moves for the configured window — that is
what turns "idle" into a closed socket on any platform, Windows included.

**In-flight connections are exempt from `idle`.** hyper polls the read side while
a handler runs or a streaming (SSE / `Response::stream`) body is being written,
purely to watch for client disconnect. Arming `idle` on that poll killed any
handler or stream that outlived `idle_timeout` — a 300 ms handler under
`idle_timeout = 100 ms` never returned. Each connection therefore carries an
`in_flight` flag: set when the service future starts, cleared when the whole
response body ends or drops (`InFlightBody`, which wraps `ResBody` so any stream
counts), and consulted in `TimedIo::poll_read` — while set, the read is polled
but never armed. `idle` guards only the keep-alive gap. The flag covers a
streaming *upload* too: it is already set before `handle_request`, so a handler
slowly draining `IncomingBody` is never reaped by `idle`. Buffered body reads
stay bounded by `read_body`'s `read_timeout`; streaming bodies are bounded by the
handler; response writes by `write_timeout`.

`write_busy` runs under `min(write_timeout, 2 s)`, so slow-reading clients in a
flood cannot pin all 256 reject slots for the full write budget. `Server::bind`
passes `(bind, port)` to `TcpListener::bind`, so `::1` / `::` bind without any
bracket formatting.

## Startup & shutdown details

- `BoundServer::serve()` installs a Ctrl-C handler (`expect`: if the OS cannot
  install one, the process can never be stopped — not a survivable state).
- `serve_until(fut)` is the primitive; tests drive it with a oneshot.
- Graceful drain uses `hyper_util::server::graceful::GracefulShutdown`; the
  drain is bounded by `shutdown_drain_timeout`, then remaining connections are
  abandoned with a warning.
- `TCP_NODELAY` is set on every accepted socket (Windows delayed-ACK otherwise
  costs milliseconds per response).
- `spawn_blocking` is re-exported so handlers touching the filesystem or an
  in-process engine never block a reactor thread.

## Logging

`ServerConfig::logger: Option<nlogger::Logger>`; subsystem is `"nhttp"`.
Logged: startup (address + limits), shutdown start/complete, drain timeout,
5xx responses with method/path/status, 503 rejections with the live count,
`TCP_NODELAY` failures, 503 write failures/timeouts, and connection errors at
`debug`. nLogger writes human lines to the session file and JSONL to
`logger.main_log_file()` — tests assert the JSONL (`"type":"nhttp"`).

## Build and test

```
cargo fmt
cargo test                     # 22 tests, gates included
cargo test --features sse      # + SSE streaming (24)
cargo check --examples
cargo clippy --all-targets --features sse -- -D warnings
```

`.cargo/config.toml` (gitignored) patches `nlogger` to `D:/DEV/nLogger/rust` on
Badkid. The manifest keeps `git = ".../nLogger", tag = "v0.1.0"` so CI and other
machines resolve the tag. Never commit the patch file; never remove the tag from
`Cargo.toml`.

## Known limits (Phase 1)

- HTTP/2 not enabled (hyper `http1` only). Add `http2` feature + ALPN when a
  consumer needs it.
- No WebSocket. `ws` arrives with the first real consumer; do not scaffold it.
- `Response::stream` exists in the default build; `Response::sse` remains behind
  the `sse` feature so v0.1.0 callers keep their `#[cfg(feature = "sse")]`
  gates compiling unchanged.
- Streaming request bodies have no server-side timeout: a handler that never
  gives up reading holds the connection. That is deliberate — a 2 GiB upload has
  no honest server-side deadline — but it means streaming handlers must implement
  their own idle/abort policy.
- No compression, no CORS, no static file serving — those belong to the services
  or nPort, not the transport core.
