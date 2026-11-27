# nHttp

Lean HTTP/1.1 transport core for the **n000b.org** Rust stack — one shared crate
that nDB, nVDB, nMedia, nGateway and the bundled runner all serve through.

Bare `tokio` + `hyper` 1.x. No `axum`, no `tower`, no middleware tower of
babble. A router, a request, a response, and four gates that decide whether a
transport is safe to put in front of real workloads.

Part of **The Machine**, the personal lab that precedes the open-source
**n000b.org** platform (the `n` in every crate name).

**v0.2.0** adds three capabilities with no new dependencies and no breaking
changes: wildcard tail routes (`*name`), general streaming responses
(`Response::stream`), and opt-in streaming request bodies (`post_stream`,
`put_stream`, `route_stream`).

```rust
use nhttp::{Request, Response, Router, Server, ServerConfig, StatusCode};

#[derive(Clone)]
struct App;

#[tokio::main]
async fn main() -> Result<(), nhttp::ServerError> {
    let router: Router<App> = Router::new()
        .get("/health", |_: App, _: Request| async move {
            Response::json_raw(StatusCode::OK, r#"{"ok":true}"#)
        })
        .get("/v2/dbs/:name/files/gc", |_: App, req: Request| async move {
            Response::text(StatusCode::OK, format!("gc {}", req.param("name").unwrap_or_default()))
        });

    let bound = Server::bind(ServerConfig::default(), router, App)?;
    println!("listening on http://{}", bound.local_addr());
    bound.serve().await
}
```

## What it guarantees

- **Idle sockets never starve active clients.** 100 idle keep-alive sockets plus
  20 active clients: 0 rejections, p99 well under 5 ms.
- **Backpressure is honest.** At `max_connections` the extra connection gets
  `HTTP/1.1 503` with a JSON body, immediately. No queue, no silent stall. It
  recovers by itself when the flood ends.
- **Slow-loris and half-open bodies are reaped.** Partial headers die on
  `read_timeout`; a promised body that never arrives gets `408`.
- **Shutdown drains.** In-flight handlers finish; idle keep-alive sockets close;
  the accept loop stops; the drain is bounded by `shutdown_drain_timeout`.
- **Auth is decided before the body is read.** An unauthenticated request that
  claims a 1 MB body is answered `401` without waiting for one byte — buffered
  and streaming routes alike.
- **Streams are never killed by idle.** A chunked download or SSE stream that
  outlives `idle_timeout` is unaffected, and a slow streaming upload is not
  reaped either; idle only guards the keep-alive gap.

## Config

| Field | Default | Meaning |
|---|---|---|
| `bind` | `"127.0.0.1"` | Listen address |
| `port` | `0` | `0` = ephemeral; read `BoundServer::local_addr()` |
| `token` | `None` | Bearer token; empty string is rejected at bind |
| `auth_exempt_paths` | `["/health", "/metrics"]` | Exact raw-path matches |
| `max_connections` | `1024` | Hard cap, rejects with `503` (must be `>= 1`) |
| `max_body_bytes` | 64 MiB | Buffered overflow answers `413` (must be `>= 1`); streaming routes are exempt |
| `read_timeout` | 30s | Request head + buffered body read; streaming routes own their read policy |
| `idle_timeout` | 30s | No bytes flowing on a connection |
| `write_timeout` | 30s | Single response write |
| `shutdown_drain_timeout` | 10s | In-flight drain bound |
| `logger` | `None` | `nlogger::Logger` |
| `built_in_health` | `true` | Serve `GET /health` if unclaimed |
| `built_in_metrics` | `true` | Serve `GET /metrics` if unclaimed |

Invalid config fails at `Server::bind` with `ServerError::InvalidConfig` — never
at request time.

**Streaming routes are exempt from two of these caps.** `post_stream`,
`put_stream` and `route_stream` hand the body to the handler unread: neither
`max_body_bytes` nor `read_timeout` applies. The handler owns both — its own size
cap (answering `413` itself) and its own per-chunk read deadline. Buffered routes
(`get`/`post`/`put`/`patch`/`delete`/`route`) keep both gates exactly.

## Routing rules

- `:name` marks a parameter segment; everything else is static.
- `*name` marks a **wildcard tail** and is valid only as the final segment. It
  matches **one or more** remaining segments, joined with `/` (e.g.
  `/v1/thumbnail/*path` binds `param("path") == Some("a/b/c.png")`). A `*`
  elsewhere, or with no name, panics at `route(...)` registration.
- **Static > param > wildcard**: at each position a static segment beats a
  parameter, which beats a wildcard, leftmost first. `/v1/files/gc` can never be
  shadowed by `/v1/files/:bucket` or `/v1/files/*path`.
- Path parameters and wildcard tails stay **raw** — `%2F` is neither decoded nor
  split. Query values *are* decoded (`+` → space, `%XX` → byte).
- No `HEAD` → `GET` mapping. An unmatched method/path is `404`.

## Streaming

Both directions, zero extra crates, available in the default build.

```rust
// Response body: push Bytes into an mpsc channel; each becomes a DATA frame.
let (tx, rx) = tokio::sync::mpsc::channel(8);
tokio::spawn(async move { let _ = tx.send(bytes::Bytes::from("chunk")).await; });
Response::stream(StatusCode::OK, "application/octet-stream", rx)

// Request body: the handler reads it chunk by chunk and owns the cap.
Router::new().post_stream("/upload/:name", |_: App, mut req: nhttp::StreamRequest| async move {
    let mut total = 0usize;
    while let Some(chunk) = req.body.next_chunk().await.unwrap_or(None) {
        total += chunk.len();
        if total > 2 * 1024 * 1024 * 1024 {
            return Response::error(StatusCode::PAYLOAD_TOO_LARGE, "too_large", "cap");
        }
    }
    Response::text(StatusCode::OK, format!("{total}"))
})
```

**Streaming routes own their body policy.** `post_stream` / `put_stream` /
`route_stream` receive the body unread: `max_body_bytes` and `read_timeout` are
**not** applied, and a slow streaming upload is not reaped by `idle` either — the
handler enforces its own byte cap (answering `413` itself) and its own per-chunk
read deadline. Auth is still checked before a single body byte is read. Buffered
routes (`get`/`post`/`put`/`patch`/`delete`/`route`) keep the v0.1.0 behaviour
exactly.

## Features

- `sse` — `Response::sse(rx)`: raw `text/event-stream` over
  `tokio::sync::mpsc::Receiver<Bytes>`, plus `Cache-Control: no-cache` and
  `X-Accel-Buffering: no`. It is a thin wrapper over `Response::stream`; the
  feature stays only so v0.1.0 callers keep their `cfg` gates.
- `Response::stream` itself is unconditional — no feature needed.
- WebSocket (`ws`) is deliberately **not** implemented in Phase 1. A half-wired
  feature is worse than an absent one; it arrives with the first real consumer.

## Stress client (Phase 2 hooks)

```powershell
cargo run --release --example http_concurrency_stress -- `
  --url http://127.0.0.1:8089/health --idle 100 --active 20 --iters 50 --burst 200
```

Reports p50/p99/max and a status histogram; `503` is accepted as the correct
answer under a burst.

## Using from another crate

Pin the git tag — never a branch:

```toml
[dependencies]
nhttp = { git = "https://github.com/herrbasan/nHttp", tag = "v0.2.0" }
# SSE sugar (Response::sse) is opt-in; Response::stream needs no feature:
# nhttp = { git = "https://github.com/herrbasan/nHttp", tag = "v0.2.0", features = ["sse"] }
```

To iterate against a local checkout without touching the pin, drop a
**git-ignored** `.cargo/config.toml` in the consuming workspace:

```toml
[patch."https://github.com/herrbasan/nHttp"]
nhttp = { path = "D:/DEV/nHttp" }
```

Never commit that file: a stray path patch overrides the tag everywhere the
workspace builds. Remove the patch, or bump the tag — do both, not one.

## Local build note

`.cargo/config.toml` (gitignored) patches the `nlogger` git dependency onto the
local Badkid checkout so the crate builds and tests without network access or a
tag push. CI and consumers resolve `nlogger` from the git tag in `Cargo.toml`.

## License

MIT OR Apache-2.0
