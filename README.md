# nHttp

Lean HTTP/1.1 transport core for the nTeligence Rust stack — one shared crate
that nDB, nVDB, nGateway and the bundled runner all serve through.

Bare `tokio` + `hyper` 1.x. No `axum`, no `tower`, no middleware tower of
babble. A router, a request, a response, and four gates that decide whether a
transport is safe to put in front of real workloads.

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
  claims a 1 MB body is answered `401` without waiting for one byte.

## Config

| Field | Default | Meaning |
|---|---|---|
| `bind` | `"127.0.0.1"` | Listen address |
| `port` | `0` | `0` = ephemeral; read `BoundServer::local_addr()` |
| `token` | `None` | Bearer token; empty string is rejected at bind |
| `auth_exempt_paths` | `["/health", "/metrics"]` | Exact raw-path matches |
| `max_connections` | `1024` | Hard cap, rejects with `503` (must be `>= 1`) |
| `max_body_bytes` | 64 MiB | Overflow answers `413` (must be `>= 1`) |
| `read_timeout` | 30s | Request head + whole body read |
| `idle_timeout` | 30s | No bytes flowing on a connection |
| `write_timeout` | 30s | Single response write |
| `shutdown_drain_timeout` | 10s | In-flight drain bound |
| `logger` | `None` | `nlogger::Logger` |
| `built_in_health` | `true` | Serve `GET /health` if unclaimed |
| `built_in_metrics` | `true` | Serve `GET /metrics` if unclaimed |

Invalid config fails at `Server::bind` with `ServerError::InvalidConfig` — never
at request time.

## Routing rules

- `:name` marks a parameter segment; everything else is static.
- **Static wins**: at each position a static segment beats a parameter, leftmost
  first. `/v2/dbs/:name/files/gc` can never be shadowed by
  `/v2/dbs/:name/files/:bucket/:filename` or `/files/:bucket`.
- Path parameters stay **raw** — `%2F` is neither decoded nor split.
  Query values *are* decoded (`+` → space, `%XX` → byte).
- No `HEAD` → `GET` mapping. An unmatched method/path is `404`.

## Features

- `sse` — `Response::sse(rx)` streams a hyper body over
  `tokio::sync::mpsc::Receiver<Bytes>`, zero extra crates. `SseEvent` frames the
  wire format.
- WebSocket (`ws`) is deliberately **not** implemented in Phase 1. A half-wired
  feature is worse than an absent one; it arrives with the first real consumer.

## Stress client (Phase 2 hooks)

```powershell
cargo run --release --example http_concurrency_stress -- `
  --url http://127.0.0.1:8089/health --idle 100 --active 20 --iters 50 --burst 200
```

Reports p50/p99/max and a status histogram; `503` is accepted as the correct
answer under a burst.

## Local build note

`.cargo/config.toml` (gitignored) patches the `nlogger` git dependency onto the
local Badkid checkout so the crate builds and tests without network access or a
tag push. CI and consumers resolve `nlogger` from the git tag in `Cargo.toml`.

## License

MIT OR Apache-2.0
