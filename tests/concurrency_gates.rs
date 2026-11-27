//! Real-TCP integration tests: the four gates a shared transport must pass,
//! plus the wire contract behind them. No mocks, no in-process shortcuts.

use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nhttp::{
    Bytes, Method, Request, Response, Router, Server, ServerConfig, ServerError, StatusCode,
    StreamRequest,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;

#[derive(Clone)]
struct App;

// ---------------------------------------------------------------- client ----

struct HttpResponse {
    status: u16,
    #[allow(dead_code)]
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn body_str(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect");
        stream.set_nodelay(true).expect("client nodelay");
        Self {
            stream,
            buf: Vec::new(),
        }
    }

    async fn write(&mut self, raw: &[u8]) -> io::Result<()> {
        self.stream.write_all(raw).await
    }

    async fn read(&mut self) -> io::Result<HttpResponse> {
        loop {
            if let Some(head_end) = find(&self.buf, b"\r\n\r\n") {
                let (status, headers) = parse_head(&self.buf[..head_end]);
                let content_length = headers
                    .iter()
                    .find(|(k, _)| k == "content-length")
                    .map(|(_, v)| v.parse::<usize>().expect("content-length"))
                    .unwrap_or(0);
                let body_start = head_end + 4;
                if self.buf.len() >= body_start + content_length {
                    let body = self.buf[body_start..body_start + content_length].to_vec();
                    self.buf.drain(..body_start + content_length);
                    return Ok(HttpResponse {
                        status,
                        headers,
                        body,
                    });
                }
            }
            self.fill().await?;
        }
    }

    /// HEAD responses carry a content-length but no body, so the body is never waited for.
    async fn read_head(&mut self) -> io::Result<HttpResponse> {
        loop {
            if let Some(head_end) = find(&self.buf, b"\r\n\r\n") {
                let (status, headers) = parse_head(&self.buf[..head_end]);
                self.buf.drain(..head_end + 4);
                return Ok(HttpResponse {
                    status,
                    headers,
                    body: Vec::new(),
                });
            }
            self.fill().await?;
        }
    }

    async fn fill(&mut self) -> io::Result<()> {
        let mut chunk = [0u8; 8192];
        let read = self.stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("closed after {:?}", self.buf.len()),
            ));
        }
        self.buf.extend_from_slice(&chunk[..read]);
        Ok(())
    }

    async fn get(&mut self, path: &str) -> HttpResponse {
        let raw = format!("GET {path} HTTP/1.1\r\nhost: test\r\n\r\n");
        self.write(raw.as_bytes()).await.expect("write request");
        self.read().await.expect("read response")
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn parse_head(head: &[u8]) -> (u16, Vec<(String, String)>) {
    let head = String::from_utf8_lossy(head).into_owned();
    let mut lines = head.split("\r\n");
    let status: u16 = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("malformed status line in {head:?}"));
    let headers = lines
        .filter_map(|line| {
            line.split_once(':')
                .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        })
        .collect();
    (status, headers)
}

/// HEAD has no body on the wire even when the head advertises a content-length.
async fn head_request(addr: SocketAddr, path: &str) -> HttpResponse {
    let mut client = Client::connect(addr).await;
    client
        .write(format!("HEAD {path} HTTP/1.1\r\nhost: test\r\n\r\n").as_bytes())
        .await
        .expect("write head request");
    client.read_head().await.expect("read head")
}

/// One-shot request on a fresh connection.
async fn request(addr: SocketAddr, raw: &str) -> HttpResponse {
    let mut client = Client::connect(addr).await;
    client.write(raw.as_bytes()).await.expect("write request");
    client.read().await.expect("read response")
}

// ---------------------------------------------------------------- server ----

struct TestServer {
    addr: SocketAddr,
    metrics: std::sync::Arc<nhttp::Metrics>,
    shutdown: oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<Result<(), ServerError>>,
}

impl TestServer {
    async fn stop(self) {
        let _ = self.shutdown.send(());
        tokio::time::timeout(Duration::from_secs(5), self.handle)
            .await
            .expect("server task did not finish")
            .expect("server task panicked")
            .expect("server returned an error");
    }
}

async fn start<S>(config: ServerConfig, router: Router<S>, state: S) -> TestServer
where
    S: Clone + Send + Sync + 'static,
{
    let bound = Server::bind(config, router, state).expect("bind");
    let addr = bound.local_addr();
    let metrics = bound.metrics();
    let (shutdown, rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        bound
            .serve_until(async move {
                let _ = rx.await;
            })
            .await
    });
    TestServer {
        addr,
        metrics,
        shutdown,
        handle,
    }
}

fn plain_router() -> Router<App> {
    Router::new()
        .get("/plain", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "plain")
        })
        .post("/echo", |_: App, req: Request| async move {
            let body = String::from_utf8_lossy(&req.body).into_owned();
            Response::text(StatusCode::OK, format!("{}:{}", req.body.len(), body))
        })
}

async fn wait_for(mut condition: impl FnMut() -> bool, what: &str) {
    for _ in 0..400 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

fn p99(samples: &mut [u128]) -> u128 {
    samples.sort_unstable();
    let index = ((samples.len() as f64) * 0.99).ceil() as usize;
    samples[index.saturating_sub(1).min(samples.len() - 1)]
}

// ----------------------------------------------------------------- gates ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate1_idle_sockets_never_starve_active_clients() {
    let config = ServerConfig {
        idle_timeout: Duration::from_secs(60),
        ..Default::default()
    };
    let server = start(config, plain_router(), App).await;
    let addr = server.addr;

    // 100 sockets that finish one request and then sit idle.
    let mut idle = Vec::new();
    for _ in 0..100 {
        let mut client = Client::connect(addr).await;
        let response = client.get("/plain").await;
        assert_eq!(response.status, 200);
        idle.push(client);
    }

    // 20 active clients, 50 keep-alive requests each.
    let mut tasks = Vec::new();
    for _ in 0..20 {
        let addr = server.addr;
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(addr).await;
            // Warm-up so connect/handshake never lands in the sample set.
            for _ in 0..5 {
                assert_eq!(client.get("/plain").await.status, 200);
            }
            let mut latencies = Vec::with_capacity(50);
            let mut rejections = 0;
            for _ in 0..50 {
                let started = Instant::now();
                let response = client.get("/plain").await;
                latencies.push(started.elapsed().as_micros());
                if response.status == 503 {
                    rejections += 1;
                }
                assert_eq!(
                    response.status, 200,
                    "expected 200, got {}",
                    response.status
                );
            }
            (latencies, rejections)
        }));
    }

    let mut all = Vec::new();
    let mut rejections = 0;
    for task in tasks {
        let (mut latencies, rejected) = task.await.expect("client task");
        all.append(&mut latencies);
        rejections += rejected;
    }

    assert_eq!(rejections, 0, "idle sockets caused 503s");
    assert_eq!(server.metrics.snapshot().rejected_503, 0);
    let measured = p99(&mut all);
    println!(
        "gate1: {} requests, p99 = {}us ({}ms), total rejections = {}",
        all.len(),
        measured,
        measured as f64 / 1000.0,
        rejections
    );
    assert!(measured < 5_000, "p99 {measured}us exceeds the 5ms budget");

    drop(idle);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate2_burst_backpressure_is_clean_and_recovers() {
    let config = ServerConfig {
        max_connections: 32,
        idle_timeout: Duration::from_secs(30),
        ..Default::default()
    };
    let server = start(config, plain_router(), App).await;
    let addr = server.addr;

    // 200 connections that say nothing: 32 get permits, the rest must be told 503.
    let mut sockets = Vec::new();
    for _ in 0..200 {
        sockets.push(TcpStream::connect(addr).await.expect("burst connect"));
    }

    let mut readers = Vec::new();
    for mut socket in sockets {
        readers.push(tokio::spawn(async move {
            let mut buf = [0u8; 512];
            match tokio::time::timeout(Duration::from_millis(500), socket.read(&mut buf)).await {
                Ok(Ok(read)) if read > 0 => {
                    Some(String::from_utf8_lossy(&buf[..read]).into_owned())
                }
                _ => None,
            }
        }));
    }
    let mut rejections = 0;
    for reader in readers {
        if let Some(head) = reader.await.expect("reader task") {
            if head.starts_with("HTTP/1.1 503") {
                rejections += 1;
                assert!(
                    head.contains("service_unavailable"),
                    "503 body missing error code: {head}"
                );
            }
        }
    }
    assert!(
        rejections >= 150,
        "expected a clean 503 for the flood, saw {rejections}"
    );

    wait_for(
        || server.metrics.snapshot().active_connections == 0,
        "active_connections back to 0",
    )
    .await;

    let response = request(
        addr,
        "GET /plain HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(response.status, 200, "server did not recover after a burst");
    assert!(server.metrics.snapshot().rejected_503 >= 150);
    println!(
        "gate2: {rejections} x 503, metrics = {:?}",
        server.metrics.snapshot()
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate3_slow_loris_and_half_open_are_reaped() {
    let config = ServerConfig {
        read_timeout: Duration::from_millis(250),
        idle_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let server = start(config, plain_router(), App).await;
    let addr = server.addr;

    // 15 clients that dribble a header and stop.
    let mut loris = Vec::new();
    for _ in 0..15 {
        let mut socket = TcpStream::connect(addr).await.expect("loris connect");
        socket
            .write_all(b"GET /plain HTTP/1.1\r\nhost: test\r\n")
            .await
            .expect("partial header");
        loris.push(socket);
    }

    // One client that promises a body and stops sending.
    let mut half_open = TcpStream::connect(addr).await.expect("half-open connect");
    half_open
        .write_all(b"POST /echo HTTP/1.1\r\nhost: test\r\ncontent-length: 100\r\n\r\nabcde")
        .await
        .expect("partial body");

    // Healthy clients keep working while those sockets are stalled.
    for _ in 0..20 {
        let response = request(
            addr,
            "GET /plain HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(
            response.status, 200,
            "healthy client blocked by loris sockets"
        );
    }

    // Every loris socket must be closed by the header timeout.
    for mut socket in loris {
        let mut buf = [0u8; 256];
        let read = tokio::time::timeout(Duration::from_secs(3), socket.read(&mut buf))
            .await
            .expect("loris socket was never reaped")
            .expect("loris read failed");
        assert_eq!(read, 0, "expected EOF on a reaped slow-loris socket");
    }

    // The half-open body gets a 408, then the connection closes.
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), half_open.read_to_end(&mut buf))
        .await
        .expect("half-open socket was never reaped")
        .expect("half-open read failed");
    let raw = String::from_utf8_lossy(&buf);
    assert!(
        raw.starts_with("HTTP/1.1 408"),
        "expected a 408 for the stalled body, got {raw:?}"
    );

    println!("gate3: 15 loris sockets reaped, half-open body -> 408");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate4_graceful_shutdown_drains_in_flight_requests() {
    let router: Router<App> = Router::new()
        .get("/slow", |_: App, _: Request| async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            Response::text(StatusCode::OK, "drained")
        })
        .get("/plain", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "plain")
        });
    let server = start(
        ServerConfig {
            shutdown_drain_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        router,
        App,
    )
    .await;
    let addr = server.addr;

    // 20 idle keep-alive sockets that would block a naive shutdown.
    let mut idle = Vec::new();
    for _ in 0..20 {
        let mut client = Client::connect(addr).await;
        assert_eq!(client.get("/plain").await.status, 200);
        idle.push(client);
    }

    let mut inflight = Client::connect(addr).await;
    inflight
        .write(b"GET /slow HTTP/1.1\r\nhost: test\r\n\r\n")
        .await
        .expect("write slow request");
    tokio::time::sleep(Duration::from_millis(40)).await;

    let started = Instant::now();
    let _ = server.shutdown.send(());
    let response = inflight.read().await.expect("in-flight response");
    assert_eq!(response.status, 200, "in-flight request was cut off");
    assert_eq!(response.body_str(), "drained");

    tokio::time::timeout(Duration::from_secs(5), server.handle)
        .await
        .expect("server did not exit")
        .expect("server task panicked")
        .expect("server returned an error");
    println!(
        "gate4: drained in {:?} with 20 idle sockets open",
        started.elapsed()
    );

    drop(idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_keep_alive_sockets_are_closed_at_idle_timeout() {
    // read_timeout stays long on purpose: this proves the idle guard, not
    // hyper's header timer, is what reaps an idle keep-alive socket.
    let config = ServerConfig {
        read_timeout: Duration::from_secs(30),
        idle_timeout: Duration::from_millis(250),
        ..Default::default()
    };
    let server = start(config, plain_router(), App).await;
    let addr = server.addr;

    let mut client = Client::connect(addr).await;
    assert_eq!(client.get("/plain").await.status, 200);

    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(3), client.stream.read(&mut buf))
        .await
        .expect("idle keep-alive socket stayed open past idle_timeout")
        .expect("idle read failed");
    assert_eq!(read, 0, "expected EOF on the idle socket");

    // Active sockets are untouched: 12 requests 100ms apart, all 200.
    let mut active = Client::connect(addr).await;
    for _ in 0..12 {
        assert_eq!(active.get("/plain").await.status, 200);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hyper_header_timeout_also_covers_the_idle_gap() {
    // Documented hyper 1.x behaviour: `header_read_timeout` starts when the
    // connection is ready for the next head, so it reaps an idle keep-alive
    // socket too. Consequence: effective idle = min(read_timeout, idle_timeout).
    let config = ServerConfig {
        read_timeout: Duration::from_millis(200),
        idle_timeout: Duration::from_secs(30),
        ..Default::default()
    };
    let server = start(config, plain_router(), App).await;

    let mut client = Client::connect(server.addr).await;
    assert_eq!(client.get("/plain").await.status, 200);

    let started = Instant::now();
    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(3), client.stream.read(&mut buf))
        .await
        .expect("header timeout did not close the idle socket")
        .expect("idle read failed");
    assert_eq!(read, 0, "expected EOF");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "idle socket outlived read_timeout by {:?}",
        started.elapsed()
    );
    println!(
        "hyper header_read_timeout reaped the idle socket after {:?} (read_timeout=200ms, idle_timeout=30s)",
        started.elapsed()
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_handler_survives_short_idle_timeout() {
    // hyper polls the read side while a handler runs (client-disconnect watch),
    // so an idle guard armed on that poll would kill a 250ms handler under a
    // 100ms idle budget. The in-flight flag must suppress it — and must still
    // let the idle guard reap the same socket in the keep-alive gap afterwards.
    let router: Router<App> = Router::new()
        .get("/slow", |_: App, _: Request| async move {
            tokio::time::sleep(Duration::from_millis(250)).await;
            Response::text(StatusCode::OK, "slow")
        })
        .get("/plain", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "plain")
        });
    let server = start(
        ServerConfig {
            idle_timeout: Duration::from_millis(100),
            read_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        router,
        App,
    )
    .await;

    let mut client = Client::connect(server.addr).await;
    let response = client.get("/slow").await;
    assert_eq!(
        response.status, 200,
        "a 250ms handler was killed by a 100ms idle timeout"
    );
    assert_eq!(response.body_str(), "slow");

    // Same socket, now idle in the keep-alive gap: idle_timeout applies again.
    let started = Instant::now();
    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(3), client.stream.read(&mut buf))
        .await
        .expect("idle keep-alive socket stayed open past idle_timeout")
        .expect("idle read failed");
    assert_eq!(read, 0, "expected EOF on the idle socket");
    println!(
        "slow handler: 200 OK, idle socket reaped after {:?}",
        started.elapsed()
    );

    server.stop().await;
}

#[cfg(feature = "sse")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sse_stream_survives_past_idle_timeout() {
    use nhttp::SseEvent;

    let router: Router<App> = Router::new().get("/events", |_: App, _: Request| async move {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            for index in 0..3 {
                let frame = SseEvent::new(format!("tick {index}"))
                    .event("tick")
                    .id(index.to_string())
                    .encode();
                if tx.send(frame).await.is_err() {
                    return;
                }
                if index < 2 {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }
            }
        });
        Response::sse(rx)
    });
    let server = start(
        ServerConfig {
            idle_timeout: Duration::from_millis(100),
            read_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        router,
        App,
    )
    .await;

    let mut stream = TcpStream::connect(server.addr).await.expect("connect");
    stream
        .write_all(b"GET /events HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n")
        .await
        .expect("write");
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
        .await
        .expect("sse stream was killed by idle_timeout")
        .expect("sse read");
    let text = String::from_utf8_lossy(&raw);
    assert!(text.starts_with("HTTP/1.1 200"), "unexpected head: {text}");
    for index in 0..3 {
        assert!(
            text.contains(&format!("data: tick {index}")),
            "missing frame {index} in {text}"
        );
    }
    println!("sse: 3 events delivered across a 100ms idle timeout");

    server.stop().await;
}

// ------------------------------------------------------ wire contract ----

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_is_checked_before_the_body_is_read() {
    let config = ServerConfig {
        token: Some("s3cret".to_string()),
        read_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let server = start(config, plain_router(), App).await;
    let addr = server.addr;

    // Claims a 1 MB body, sends none: a server that reads first would hang.
    let started = Instant::now();
    let unauth = request(
        addr,
        "POST /echo HTTP/1.1\r\nhost: test\r\ncontent-length: 1000000\r\n\r\n",
    )
    .await;
    assert_eq!(unauth.status, 401);
    assert!(unauth.body_str().contains("\"ok\":false"));
    assert!(
        started.elapsed() < Duration::from_millis(1000),
        "401 arrived only after {:?} — the body was read first",
        started.elapsed()
    );

    let wrong = request(
        addr,
        "GET /plain HTTP/1.1\r\nhost: test\r\nauthorization: Bearer xxxxxx\r\n\r\n",
    )
    .await;
    assert_eq!(
        wrong.status, 401,
        "same-length wrong token must be rejected"
    );

    let ok = request(
        addr,
        "GET /plain HTTP/1.1\r\nhost: test\r\nauthorization: Bearer s3cret\r\n\r\n",
    )
    .await;
    assert_eq!(ok.status, 200);

    let exempt = request(addr, "GET /health HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(exempt.status, 200, "/health must stay reachable");

    server.stop().await;

    // Strict mode: no exempt paths at all.
    let strict = ServerConfig {
        token: Some("s3cret".to_string()),
        auth_exempt_paths: Vec::new(),
        ..Default::default()
    };
    let server = start(strict, plain_router(), App).await;
    let locked = request(server.addr, "GET /health HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(locked.status, 401, "strict mode must protect /health");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_bodies_are_refused_with_413() {
    let config = ServerConfig {
        max_body_bytes: 1024,
        ..Default::default()
    };
    let server = start(config, plain_router(), App).await;

    let mut client = Client::connect(server.addr).await;
    let head = "POST /echo HTTP/1.1\r\nhost: test\r\ncontent-length: 4096\r\n\r\n";
    client.write(head.as_bytes()).await.expect("head");
    // 2048 bytes is already over the 1024 ceiling; the server must answer
    // without waiting for the rest of the promised body.
    client.write(&vec![b'a'; 2048]).await.expect("partial body");
    let response = client.read().await.expect("413 response");
    assert_eq!(response.status, 413);
    assert!(response.body_str().contains("body_too_large"));

    // An unrouted path keeps the same gate order: the body is read (and
    // refused) before the 404 is decided.
    let mut unrouted = Client::connect(server.addr).await;
    unrouted
        .write(b"POST /nope HTTP/1.1\r\nhost: test\r\ncontent-length: 4096\r\n\r\n")
        .await
        .expect("unrouted head");
    unrouted
        .write(&vec![b'a'; 2048])
        .await
        .expect("unrouted body");
    let unrouted_response = unrouted.read().await.expect("unrouted 413");
    assert_eq!(
        unrouted_response.status, 413,
        "unrouted oversized bodies must still answer 413"
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn static_segments_win_over_params() {
    let router: Router<App> = Router::new()
        .get(
            "/v2/dbs/:name/files/gc",
            |_: App, req: Request| async move {
                Response::text(
                    StatusCode::OK,
                    format!("gc:{}", req.param("name").unwrap_or("<none>")),
                )
            },
        )
        .get(
            "/v2/dbs/:name/files/:bucket/:filename",
            |_: App, req: Request| async move {
                Response::text(
                    StatusCode::OK,
                    format!(
                        "file:{}/{}/{}",
                        req.param("name").unwrap_or("<none>"),
                        req.param("bucket").unwrap_or("<none>"),
                        req.param("filename").unwrap_or("<none>")
                    ),
                )
            },
        )
        .get("/files/:bucket", |_: App, req: Request| async move {
            Response::text(
                StatusCode::OK,
                format!("bucket:{}", req.param("bucket").unwrap_or("<none>")),
            )
        })
        .get("/raw/:value", |_: App, req: Request| async move {
            Response::text(
                StatusCode::OK,
                req.param("value").unwrap_or("<none>").to_string(),
            )
        })
        .get("/query", |_: App, req: Request| async move {
            Response::text(
                StatusCode::OK,
                format!(
                    "{}|{}",
                    req.query_param("name").unwrap_or_default(),
                    req.query_param("spaced").unwrap_or_default()
                ),
            )
        });
    let server = start(ServerConfig::default(), router, App).await;
    let addr = server.addr;

    let gc = request(
        addr,
        "GET /v2/dbs/mydb/files/gc HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(gc.body_str(), "gc:mydb");

    let file = request(
        addr,
        "GET /v2/dbs/mydb/files/b1/f.txt HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(file.body_str(), "file:mydb/b1/f.txt");

    let bucket = request(addr, "GET /files/b1 HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(bucket.body_str(), "bucket:b1");

    // Path parameters stay raw: %2F is not decoded, nor split.
    let raw = request(addr, "GET /raw/a%2Fb HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(raw.body_str(), "a%2Fb", "path params must stay undecoded");

    // Query values are decoded (+ and %XX).
    let query = request(
        addr,
        "GET /query?name=a+b%20c&spaced=%2Fyes%2F HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(query.body_str(), "a b c|/yes/");

    // No HEAD->GET fallback, and no cross-method fallback.
    let head = head_request(addr, "/files/b1").await;
    assert_eq!(head.status, 404);
    let method_miss = request(addr, "POST /files/b1 HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(method_miss.status, 404);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_endpoint_reports_live_counters() {
    let server = start(ServerConfig::default(), plain_router(), App).await;
    let addr = server.addr;

    assert_eq!(
        request(addr, "GET /plain HTTP/1.1\r\nhost: test\r\n\r\n")
            .await
            .status,
        200
    );
    assert_eq!(
        request(addr, "GET /nope HTTP/1.1\r\nhost: test\r\n\r\n")
            .await
            .status,
        404
    );

    let metrics = request(addr, "GET /metrics HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(metrics.status, 200);
    let body = metrics.body_str();
    println!("metrics: {body}");
    for field in [
        "active_connections",
        "total_requests",
        "rejected_503",
        "status_2xx",
        "status_4xx",
        "status_5xx",
        "uptime_ms",
    ] {
        assert!(
            body.contains(&format!("\"{field}\"")),
            "missing {field} in {body}"
        );
    }
    assert!(json_number(&body, "total_requests") >= 3);
    assert!(json_number(&body, "status_4xx") >= 1);

    server.stop().await;
}

fn json_number(body: &str, key: &str) -> u64 {
    let needle = format!("\"{key}\":");
    let start = body.find(&needle).expect("field") + needle.len();
    body[start..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .expect("number")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn built_in_endpoints_can_be_disabled() {
    let server = start(
        ServerConfig {
            built_in_health: false,
            built_in_metrics: false,
            ..Default::default()
        },
        plain_router(),
        App,
    )
    .await;

    assert_eq!(
        request(server.addr, "GET /health HTTP/1.1\r\nhost: test\r\n\r\n")
            .await
            .status,
        404
    );
    assert_eq!(
        request(server.addr, "GET /metrics HTTP/1.1\r\nhost: test\r\n\r\n")
            .await
            .status,
        404
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_config_fails_fast() {
    let zero_connections = Server::bind(
        ServerConfig {
            max_connections: 0,
            ..Default::default()
        },
        plain_router(),
        App,
    );
    assert!(matches!(
        zero_connections,
        Err(ServerError::InvalidConfig(_))
    ));

    let zero_body = Server::bind(
        ServerConfig {
            max_body_bytes: 0,
            ..Default::default()
        },
        plain_router(),
        App,
    );
    assert!(matches!(zero_body, Err(ServerError::InvalidConfig(_))));

    let empty_token = Server::bind(
        ServerConfig {
            token: Some(String::new()),
            ..Default::default()
        },
        plain_router(),
        App,
    );
    assert!(matches!(empty_token, Err(ServerError::InvalidConfig(_))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_covers_every_method_verb() {
    let router: Router<App> = Router::new()
        .route(Method::GET, "/verb", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "get")
        })
        .post("/verb2", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "post")
        })
        .put("/verb3", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "put")
        })
        .patch("/verb4", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "patch")
        })
        .delete("/verb5", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "delete")
        })
        .options("/verb6", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "options")
        })
        .head("/verb7", |_: App, _: Request| async move {
            Response::empty(StatusCode::OK)
        });
    let server = start(ServerConfig::default(), router, App).await;
    let addr = server.addr;

    for (method, path, expected) in [
        ("GET", "/verb", "get"),
        ("POST", "/verb2", "post"),
        ("PUT", "/verb3", "put"),
        ("PATCH", "/verb4", "patch"),
        ("DELETE", "/verb5", "delete"),
        ("OPTIONS", "/verb6", "options"),
    ] {
        let response = request(
            addr,
            &format!("{method} {path} HTTP/1.1\r\nhost: test\r\n\r\n"),
        )
        .await;
        assert_eq!(response.status, 200, "{method} {path}");
        assert_eq!(response.body_str(), expected, "{method} {path}");
    }
    let head = head_request(addr, "/verb7").await;
    assert_eq!(head.status, 200);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nlogger_receives_lifecycle_and_error_lines() {
    let logs_dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("nlogger-{}", std::process::id()));
    let logger =
        nlogger::Logger::new(nlogger::Config::new("nhttp-test", &logs_dir).with_stdout_echo(false))
            .expect("logger");

    let router: Router<App> = Router::new()
        .get("/boom", |_: App, _: Request| async move {
            Response::error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "boom",
                "handler exploded",
            )
        })
        .get("/ok", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "ok")
        });
    let server = start(
        ServerConfig {
            logger: Some(logger.clone()),
            ..Default::default()
        },
        router,
        App,
    )
    .await;

    assert_eq!(
        request(server.addr, "GET /ok HTTP/1.1\r\nhost: test\r\n\r\n")
            .await
            .status,
        200
    );
    assert_eq!(
        request(server.addr, "GET /boom HTTP/1.1\r\nhost: test\r\n\r\n")
            .await
            .status,
        500
    );
    server.stop().await;

    let written = std::fs::read_to_string(logger.session_file()).expect("session log");
    assert!(
        written.contains("[nhttp] listening on http://"),
        "no human-readable startup line in {written}"
    );

    let jsonl = std::fs::read_to_string(logger.main_log_file()).expect("main log");
    for (index, line) in jsonl.lines().enumerate() {
        assert!(
            line.starts_with('{') && line.ends_with('}'),
            "line {index} is not JSONL: {line}"
        );
    }
    assert!(
        jsonl.contains("\"type\":\"nhttp\""),
        "no nhttp subsystem in JSONL: {jsonl}"
    );
    assert!(jsonl.contains("listening on http://"), "no startup line");
    assert!(jsonl.contains("shutdown"), "no shutdown line");
    assert!(jsonl.contains("\"level\":\"ERROR\""), "no error level line");
    assert!(jsonl.contains("GET /boom -> 500"), "no 5xx line");
    assert!(jsonl.ends_with('\n'), "log must be JSONL");
}

#[cfg(feature = "sse")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sse_streams_frames_over_a_live_body() {
    use nhttp::SseEvent;

    let router: Router<App> = Router::new().get("/events", |_: App, _: Request| async move {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            for index in 0..3 {
                let frame = SseEvent::new(format!("tick {index}"))
                    .event("tick")
                    .id(index.to_string())
                    .encode();
                if tx.send(frame).await.is_err() {
                    return;
                }
            }
        });
        Response::sse(rx)
    });
    let server = start(ServerConfig::default(), router, App).await;

    let mut stream = TcpStream::connect(server.addr).await.expect("connect");
    stream
        .write_all(b"GET /events HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n")
        .await
        .expect("write");
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
        .await
        .expect("sse stream did not end")
        .expect("sse read");
    let text = String::from_utf8_lossy(&raw);
    assert!(text.starts_with("HTTP/1.1 200"), "unexpected head: {text}");
    assert!(text.contains("text/event-stream"), "missing content type");
    // `sse` delegates to `stream`; these two headers must survive that path.
    assert!(text.contains("cache-control: no-cache"), "missing no-cache");
    assert!(
        text.contains("x-accel-buffering: no"),
        "missing x-accel-buffering"
    );
    for index in 0..3 {
        assert!(
            text.contains(&format!("data: tick {index}")),
            "missing frame {index} in {text}"
        );
        assert!(text.contains(&format!("id: {index}")), "missing id {index}");
    }
    assert!(text.contains("event: tick"));

    server.stop().await;
}

// ------------------------------------------------- wildcard + streaming ----

/// Decode a `transfer-encoding: chunked` response body so the test compares the
/// payload the client actually received, not the wire framing.
fn decode_chunked(raw: &[u8]) -> Vec<u8> {
    let head_end = find(raw, b"\r\n\r\n").expect("response head") + 4;
    let mut out = Vec::new();
    let mut pos = head_end;
    loop {
        let line_end = pos + find(&raw[pos..], b"\r\n").expect("chunk size line");
        let line = String::from_utf8_lossy(&raw[pos..line_end]).into_owned();
        let size_text = line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_text, 16).expect("chunk size in hex");
        pos = line_end + 2;
        if size == 0 {
            return out;
        }
        out.extend_from_slice(&raw[pos..pos + size]);
        pos += size + 2;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wildcard_tail_matches_one_or_more_raw_segments() {
    let router: Router<App> = Router::new()
        .get("/v1/files/gc", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "gc")
        })
        .get("/v1/files/:bucket", |_: App, req: Request| async move {
            Response::text(
                StatusCode::OK,
                format!("param:{}", req.param("bucket").unwrap_or("<none>")),
            )
        })
        .get("/v1/files/*path", |_: App, req: Request| async move {
            Response::text(
                StatusCode::OK,
                format!("wild:{}", req.param("path").unwrap_or("<none>")),
            )
        })
        .get("/v1/thumbnail/*path", |_: App, req: Request| async move {
            Response::text(
                StatusCode::OK,
                format!("thumb:{}", req.param("path").unwrap_or("<none>")),
            )
        });
    let server = start(ServerConfig::default(), router, App).await;
    let addr = server.addr;

    // One remaining segment.
    let single = request(
        addr,
        "GET /v1/thumbnail/a.png HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(single.status, 200);
    assert_eq!(single.body_str(), "thumb:a.png");

    // Many remaining segments, joined with '/'.
    let multi = request(
        addr,
        "GET /v1/thumbnail/a/b/c.png HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(multi.body_str(), "thumb:a/b/c.png");

    // Values stay raw: %2F and %20 are neither decoded nor split.
    let raw = request(
        addr,
        "GET /v1/thumbnail/a%2Fb/c%20d.png HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(raw.body_str(), "thumb:a%2Fb/c%20d.png");

    // Priority: static > param > wildcard at the same position.
    let gc = request(addr, "GET /v1/files/gc HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(gc.body_str(), "gc", "static segment lost to a wildcard");
    let bucket = request(addr, "GET /v1/files/b1 HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(
        bucket.body_str(),
        "param:b1",
        "param segment lost to a wildcard"
    );
    let tail = request(
        addr,
        "GET /v1/files/b1/f.txt HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(tail.body_str(), "wild:b1/f.txt");

    // A wildcard tail requires at least one segment.
    let bare = request(addr, "GET /v1/thumbnail HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(bare.status, 404, "wildcard must not match zero segments");
    let empty = request(addr, "GET /v1/thumbnail/ HTTP/1.1\r\nhost: test\r\n\r\n").await;
    assert_eq!(empty.status, 404, "wildcard must not match zero segments");

    // Method still scopes the route.
    let wrong_method = request(
        addr,
        "POST /v1/thumbnail/a.png HTTP/1.1\r\nhost: test\r\n\r\n",
    )
    .await;
    assert_eq!(wrong_method.status, 404);

    server.stop().await;
}

#[test]
#[should_panic(expected = "must be the final segment")]
fn wildcard_outside_the_last_segment_panics_at_registration() {
    let _: Router<App> = Router::new().get("/v1/*path/more", |_: App, _: Request| async move {
        Response::empty(StatusCode::OK)
    });
}

#[test]
#[should_panic(expected = "needs a name")]
fn wildcard_without_a_name_panics_at_registration() {
    let _: Router<App> = Router::new().get("/v1/*", |_: App, _: Request| async move {
        Response::empty(StatusCode::OK)
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_response_delivers_over_two_mib_past_idle_timeout() {
    const CHUNK: usize = 64 * 1024;
    const CHUNKS: usize = 33; // 2 MiB + 64 KiB, over a 100 ms idle budget

    let router: Router<App> = Router::new().get("/download", |_: App, _: Request| async move {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            for index in 0..CHUNKS {
                // A per-chunk marker makes a lost or duplicated chunk visible.
                let mut chunk = vec![b'x'; CHUNK];
                chunk[..8].copy_from_slice(&(index as u64).to_be_bytes());
                if tx.send(Bytes::from(chunk)).await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        Response::stream(StatusCode::OK, "application/octet-stream", rx)
    });
    let server = start(
        ServerConfig {
            idle_timeout: Duration::from_millis(100),
            read_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        router,
        App,
    )
    .await;

    let mut stream = TcpStream::connect(server.addr).await.expect("connect");
    stream
        .write_all(b"GET /download HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n")
        .await
        .expect("write");
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut raw))
        .await
        .expect("streamed download was killed by idle_timeout")
        .expect("stream read");

    let text = String::from_utf8_lossy(&raw[..find(&raw, b"\r\n\r\n").unwrap_or(0)]);
    assert!(text.starts_with("HTTP/1.1 200"), "unexpected head: {text}");
    assert!(
        text.contains("content-type: application/octet-stream"),
        "custom content type lost: {text}"
    );

    let body = decode_chunked(&raw);
    assert_eq!(body.len(), CHUNK * CHUNKS, "streamed body length mismatch");
    for index in 0..CHUNKS {
        let start = index * CHUNK;
        let marker = u64::from_be_bytes(body[start..start + 8].try_into().expect("marker"));
        assert_eq!(marker as usize, index, "chunk {index} arrived out of order");
        assert!(
            body[start + 8..start + CHUNK].iter().all(|b| *b == b'x'),
            "chunk {index} payload corrupted"
        );
    }
    println!(
        "stream: {} bytes in {CHUNKS} chunks over a 100 ms idle budget",
        body.len()
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_stream_accepts_bodies_larger_than_max_body_bytes() {
    const CAP: usize = 64 * 1024;
    const UPLOAD: usize = 512 * 1024;

    let router: Router<App> = Router::new()
        .post("/upload/gc", |_: App, _: Request| async move {
            Response::text(StatusCode::OK, "static-buffered")
        })
        .post_stream(
            "/upload/:name",
            |_: App, mut req: StreamRequest| async move {
                let exact = req.body.size_hint().exact();
                let header = req.header("x-test").unwrap_or("<none>").to_string();
                let param = req.param("name").unwrap_or("<none>").to_string();
                let query = req.query_param("mode").unwrap_or_default();
                let mut total = 0usize;
                let mut chunks = 0usize;
                loop {
                    match req.body.next_chunk().await {
                        Ok(Some(chunk)) => {
                            total += chunk.len();
                            chunks += 1;
                        }
                        Ok(None) => break,
                        Err(err) => {
                            return Response::error(
                                StatusCode::BAD_REQUEST,
                                "bad_body",
                                &err.to_string(),
                            )
                        }
                    }
                }
                Response::text(
                    StatusCode::OK,
                    format!(
                        "{total}:{chunks}:{}:{header}:{param}:{query}",
                        exact.unwrap_or(0)
                    ),
                )
            },
        );
    let server = start(
        ServerConfig {
            max_body_bytes: CAP,
            read_timeout: Duration::from_secs(10),
            ..Default::default()
        },
        router,
        App,
    )
    .await;

    let mut client = Client::connect(server.addr).await;
    let head = format!(
        "POST /upload/photo.jpg?mode=fast HTTP/1.1\r\nhost: test\r\nx-test: yes\r\ncontent-length: {UPLOAD}\r\n\r\n"
    );
    client.write(head.as_bytes()).await.expect("head");
    let piece = vec![b'z'; 16 * 1024];
    for _ in 0..UPLOAD / piece.len() {
        client.write(&piece).await.expect("upload chunk");
    }
    let response = client.read().await.expect("upload response");
    assert_eq!(
        response.status,
        200,
        "streaming upload hit the buffered cap: {}",
        response.body_str()
    );
    let body = response.body_str();
    let fields: Vec<&str> = body.split(':').collect();
    assert_eq!(fields[0], UPLOAD.to_string(), "byte count mismatch");
    assert_eq!(
        fields[2],
        UPLOAD.to_string(),
        "size_hint lost the exact length"
    );
    assert_eq!(fields[3], "yes", "header missing from StreamRequest");
    assert_eq!(fields[4], "photo.jpg", "path param missing");
    assert_eq!(fields[5], "fast", "query decoding missing");
    println!("post_stream: {body} (cap {CAP})");

    // Route priority is kind-agnostic: a static buffered route still beats a
    // streaming `:param` route at the same position.
    let static_route = request(
        server.addr,
        "POST /upload/gc HTTP/1.1\r\nhost: test\r\ncontent-length: 0\r\n\r\n",
    )
    .await;
    assert_eq!(static_route.status, 200);
    assert_eq!(static_route.body_str(), "static-buffered");

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_handler_can_abort_mid_upload_with_413() {
    let router: Router<App> =
        Router::new().put_stream("/limited", |_: App, mut req: StreamRequest| async move {
            let mut total = 0usize;
            loop {
                match req.body.next_chunk().await {
                    Ok(Some(chunk)) => {
                        total += chunk.len();
                        if total > 16 * 1024 {
                            return Response::error(
                                StatusCode::PAYLOAD_TOO_LARGE,
                                "body_too_large",
                                "streaming cap exceeded, upload aborted",
                            );
                        }
                    }
                    Ok(None) => return Response::text(StatusCode::OK, format!("{total}")),
                    Err(err) => {
                        return Response::error(
                            StatusCode::BAD_REQUEST,
                            "bad_body",
                            &err.to_string(),
                        )
                    }
                }
            }
        });
    let server = start(ServerConfig::default(), router, App).await;

    let mut client = Client::connect(server.addr).await;
    let head = "PUT /limited HTTP/1.1\r\nhost: test\r\ncontent-length: 1048576\r\n\r\n";
    client.write(head.as_bytes()).await.expect("head");
    // More than the handler's 16 KiB cap, far less than the promised 1 MiB.
    client.write(&vec![b'q'; 64 * 1024]).await.expect("body");
    let response = client.read().await.expect("abort response");
    assert_eq!(response.status, 413);
    assert!(response.body_str().contains("body_too_large"));
    println!("post_stream abort: handler closed the stream with 413");

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_rejects_a_streaming_route_before_reading_the_body() {
    let router: Router<App> =
        Router::new().post_stream("/upload", |_: App, req: StreamRequest| async move {
            let mut total = 0usize;
            let mut body = req.body;
            while let Ok(Some(chunk)) = body.next_chunk().await {
                total += chunk.len();
            }
            Response::text(StatusCode::OK, format!("{total}"))
        });
    let server = start(
        ServerConfig {
            token: Some("s3cret".to_string()),
            read_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        router,
        App,
    )
    .await;

    // Claims a 1 MiB body, sends none: auth must answer from the head alone.
    let started = Instant::now();
    let unauth = request(
        server.addr,
        "POST /upload HTTP/1.1\r\nhost: test\r\ncontent-length: 1048576\r\n\r\n",
    )
    .await;
    assert_eq!(unauth.status, 401);
    assert!(unauth.body_str().contains("unauthorized"));
    assert!(
        started.elapsed() < Duration::from_millis(1000),
        "401 arrived after {:?} — the streaming body was read first",
        started.elapsed()
    );

    // The same head with a bearer token reaches the handler.
    let mut client = Client::connect(server.addr).await;
    client
        .write(
            b"POST /upload HTTP/1.1\r\nhost: test\r\nauthorization: Bearer s3cret\r\ncontent-length: 4\r\n\r\nabcd",
        )
        .await
        .expect("authorized upload");
    let ok = client.read().await.expect("authorized response");
    assert_eq!(ok.status, 200);
    assert_eq!(ok.body_str(), "4");

    server.stop().await;
}
