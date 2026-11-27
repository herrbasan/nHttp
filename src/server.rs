use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::{header, HeaderMap, Method, StatusCode};
use http_body_util::{BodyExt, Limited};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Sleep;

use crate::config::ServerConfig;
use crate::metrics::Metrics;
use crate::request::{IncomingBody, Request as NRequest, StreamRequest};
use crate::response::{ResBody, Response};
use crate::router::{RouteHandler, Router};

/// Ceiling on concurrent 503 writers, so a connection flood cannot turn into a
/// task flood.
const MAX_REJECT_TASKS: usize = 256;

/// Upper bound on how long a 503 writer may hold a reject slot: a slow-reading
/// client must not pin all 256 slots for the full `write_timeout`.
const MAX_REJECT_WRITE: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub enum ServerError {
    Io(io::Error),
    InvalidConfig(String),
    Join(tokio::task::JoinError),
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "nhttp io error: {err}"),
            Self::InvalidConfig(msg) => write!(f, "invalid nhttp config: {msg}"),
            Self::Join(err) => write!(f, "nhttp task join error: {err}"),
        }
    }
}

impl std::error::Error for ServerError {}

impl From<io::Error> for ServerError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<tokio::task::JoinError> for ServerError {
    fn from(err: tokio::task::JoinError) -> Self {
        Self::Join(err)
    }
}

/// Run a blocking task on the tokio blocking pool. Handlers that touch the
/// filesystem or an in-process engine call this instead of blocking a reactor
/// thread.
pub async fn spawn_blocking<F, R>(f: F) -> Result<R, ServerError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(ServerError::Join)
}

pub struct Server;

impl Server {
    /// Validate the config and take the listening socket. Nothing is served
    /// until `serve`/`serve_until` is awaited.
    pub fn bind<S>(
        config: ServerConfig,
        router: Router<S>,
        state: S,
    ) -> Result<BoundServer<S>, ServerError>
    where
        S: Clone + Send + Sync + 'static,
    {
        config.validate().map_err(ServerError::InvalidConfig)?;
        // A tuple address lets `::1` / `::` bind without hand-rolled brackets.
        let listener = std::net::TcpListener::bind((config.bind.as_str(), config.port))?;
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;
        Ok(BoundServer {
            listener,
            local_addr,
            config: Arc::new(config),
            router: Arc::new(router),
            state,
            metrics: Arc::new(Metrics::new()),
        })
    }
}

pub struct BoundServer<S: Clone + Send + Sync + 'static> {
    listener: std::net::TcpListener,
    local_addr: SocketAddr,
    config: Arc<ServerConfig>,
    router: Arc<Router<S>>,
    state: S,
    metrics: Arc<Metrics>,
}

impl<S: Clone + Send + Sync + 'static> BoundServer<S> {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    /// Serve until Ctrl-C, then drain.
    pub async fn serve(self) -> Result<(), ServerError> {
        let shutdown = async {
            // Registration failure means the process can never be stopped by
            // signal; that is not a condition to continue from.
            tokio::signal::ctrl_c()
                .await
                .expect("nhttp: failed to install ctrl-c handler");
        };
        self.serve_until(shutdown).await
    }

    /// Serve until `shutdown` resolves, then drain in-flight requests for at
    /// most `shutdown_drain_timeout`.
    pub async fn serve_until<F>(self, shutdown: F) -> Result<(), ServerError>
    where
        F: Future<Output = ()>,
    {
        let BoundServer {
            listener,
            local_addr,
            config,
            router,
            state,
            metrics,
        } = self;

        let listener = TcpListener::from_std(listener)?;
        let permits = Arc::new(tokio::sync::Semaphore::new(config.max_connections));
        let reject_slots = Arc::new(tokio::sync::Semaphore::new(MAX_REJECT_TASKS));
        let graceful = GracefulShutdown::new();
        tokio::pin!(shutdown);

        log_info(
            &config,
            &format!(
                "listening on http://{local_addr} (max_connections={}, max_body_bytes={})",
                config.max_connections, config.max_body_bytes
            ),
        );

        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => {
                    log_info(&config, "shutdown signal received, draining");
                    break;
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            dispatch(stream, &config, &router, &state, &metrics, &permits, &reject_slots, &graceful);
                        }
                        Err(err) => match err.kind() {
                            io::ErrorKind::ConnectionAborted | io::ErrorKind::Interrupted => {
                                log_warn(&config, &format!("accept interrupted: {err}"));
                            }
                            _ => return Err(ServerError::Io(err)),
                        },
                    }
                }
            }
        }

        match tokio::time::timeout(config.shutdown_drain_timeout, graceful.shutdown()).await {
            Ok(()) => log_info(&config, "shutdown complete"),
            Err(_) => log_warn(
                &config,
                &format!(
                    "drain timeout after {:?}, closing remaining connections",
                    config.shutdown_drain_timeout
                ),
            ),
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch<S>(
    stream: TcpStream,
    config: &Arc<ServerConfig>,
    router: &Arc<Router<S>>,
    state: &S,
    metrics: &Arc<Metrics>,
    permits: &Arc<tokio::sync::Semaphore>,
    reject_slots: &Arc<tokio::sync::Semaphore>,
    graceful: &GracefulShutdown,
) where
    S: Clone + Send + Sync + 'static,
{
    if let Err(err) = stream.set_nodelay(true) {
        log_warn(config, &format!("TCP_NODELAY failed: {err}"));
    }

    let permit = match permits.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            metrics.rejected();
            log_warn(
                config,
                &format!(
                    "connection rejected: {} active (limit {})",
                    metrics.snapshot().active_connections,
                    config.max_connections
                ),
            );
            match reject_slots.clone().try_acquire_owned() {
                Ok(slot) => {
                    let config = config.clone();
                    tokio::spawn(async move {
                        let _slot = slot;
                        write_busy(stream, &config).await;
                    });
                }
                // Every reject writer is busy: drop the socket. Closing is the
                // honest answer under a flood; the counter already recorded it.
                Err(_) => drop(stream),
            }
            return;
        }
    };

    metrics.connection_opened();
    let metrics = metrics.clone();
    let config = config.clone();
    let router = router.clone();
    let state = state.clone();
    let in_flight = Arc::new(AtomicBool::new(false));

    let io = TimedIo::new(
        stream,
        config.idle_timeout,
        config.write_timeout,
        in_flight.clone(),
    );
    let service_router = router.clone();
    let service_state = state.clone();
    let service_config = config.clone();
    let service_metrics = metrics.clone();
    let service_in_flight = in_flight.clone();
    let svc = service_fn(move |request: hyper::Request<Incoming>| {
        let router = service_router.clone();
        let state = service_state.clone();
        let config = service_config.clone();
        let metrics = service_metrics.clone();
        let in_flight = service_in_flight.clone();
        async move {
            // Marks the connection busy for the whole request/response cycle, so
            // `TimedIo` does not apply `idle` while hyper watches for disconnect.
            in_flight.store(true, Ordering::Release);
            let response = handle_request(router, state, config, metrics, request).await;
            Ok::<_, Infallible>(response.into_hyper().map(|body| InFlightBody {
                inner: body,
                in_flight,
            }))
        }
    });

    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        // hyper starts this timer while waiting for the next request head, so it
        // also reaps idle keep-alive sockets: effective idle = min(read, idle).
        .header_read_timeout(config.read_timeout)
        .keep_alive(true);
    let connection = builder.serve_connection(TokioIo::new(io), svc);
    let watched = graceful.watch(connection);

    tokio::spawn(async move {
        let _permit = permit;
        if let Err(err) = watched.await {
            log_debug(&config, &format!("connection closed: {err}"));
        }
        metrics.connection_closed();
    });
}

async fn write_busy(mut stream: TcpStream, config: &ServerConfig) {
    const BODY: &str =
        r#"{"ok":false,"error":"service_unavailable","message":"connection limit reached"}"#;
    let head = format!(
        "HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        BODY.len()
    );
    let mut out = Vec::with_capacity(head.len() + BODY.len());
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(BODY.as_bytes());

    let write = async {
        tokio::io::AsyncWriteExt::write_all(&mut stream, &out).await?;
        tokio::io::AsyncWriteExt::flush(&mut stream).await
    };
    let limit = config.write_timeout.min(MAX_REJECT_WRITE);
    match tokio::time::timeout(limit, write).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => log_warn(config, &format!("503 write failed: {err}")),
        Err(_) => log_warn(config, &format!("503 write timed out after {limit:?}")),
    }
}

/// The response body hyper drives for a connection. Clears `in_flight` exactly
/// when the whole body — an SSE stream included — has finished or been dropped,
/// which is what re-enables `TimedIo`'s idle guard in the keep-alive gap.
struct InFlightBody {
    inner: ResBody,
    in_flight: Arc<AtomicBool>,
}

impl Body for InFlightBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_frame(cx);
        if matches!(polled, Poll::Ready(None)) {
            this.in_flight.store(false, Ordering::Release);
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for InFlightBody {
    fn drop(&mut self) {
        self.in_flight.store(false, Ordering::Release);
    }
}

/// The route decides when the body is read, not the other way round. A
/// streaming route is handed the live body without a byte buffered or a cap
/// applied; a buffered route (and an unrouted path, which must keep answering
/// `413` for an oversized body) goes through `read_body` exactly as before.
async fn handle_request<S>(
    router: Arc<Router<S>>,
    state: S,
    config: Arc<ServerConfig>,
    metrics: Arc<Metrics>,
    request: hyper::Request<Incoming>,
) -> Response
where
    S: Clone + Send + Sync + 'static,
{
    metrics.request_started();
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().to_string();
    let query = parts.uri.query().map(str::to_string);

    // Auth is decided on the head alone: an unauthenticated body is never read,
    // buffered or streaming.
    if let Some(token) = &config.token {
        if !config.is_auth_exempt(&path) && !authorized(&parts.headers, token) {
            let response = Response::error(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "missing or invalid bearer token",
            );
            metrics.record_status(response.status);
            return response;
        }
    }

    let matched = router.lookup(&parts.method, &path);
    let method = parts.method.clone();

    let response = match matched {
        Some((RouteHandler::Streaming(handler), params)) => {
            let request = StreamRequest {
                method: parts.method,
                path: path.clone(),
                query,
                headers: parts.headers,
                params,
                body: IncomingBody::new(body),
            };
            handler.call(state, request).await
        }
        Some((RouteHandler::Buffered(handler), params)) => {
            let body = match read_body(body, &config).await {
                Ok(body) => body,
                Err(response) => {
                    metrics.record_status(response.status);
                    return response;
                }
            };
            let request = NRequest {
                method: parts.method,
                path: path.clone(),
                query,
                headers: parts.headers,
                params,
                body,
            };
            handler.call(state, request).await
        }
        None => {
            // Read for the gate semantics only: an unrouted oversized body
            // still answers 413 before the 404, and a stalled body 408.
            if let Err(response) = read_body(body, &config).await {
                metrics.record_status(response.status);
                return response;
            }
            match builtin(&config, &metrics, &parts.method, &path) {
                Some(response) => response,
                None => Response::error(
                    StatusCode::NOT_FOUND,
                    "not_found",
                    &format!("no route for {} {}", parts.method, path),
                ),
            }
        }
    };

    metrics.record_status(response.status);
    if response.status.is_server_error() {
        log_error(&config, &format!("{method} {path} -> {}", response.status));
    }
    response
}

async fn read_body(body: Incoming, config: &ServerConfig) -> Result<Bytes, Response> {
    let limited = Limited::new(body, config.max_body_bytes);
    match tokio::time::timeout(config.read_timeout, limited.collect()).await {
        Ok(Ok(collected)) => Ok(collected.to_bytes()),
        Ok(Err(err)) => {
            if err
                .downcast_ref::<http_body_util::LengthLimitError>()
                .is_some()
            {
                Err(Response::error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "body_too_large",
                    &format!("request body exceeds {} bytes", config.max_body_bytes),
                ))
            } else {
                Err(Response::error(
                    StatusCode::BAD_REQUEST,
                    "bad_body",
                    &format!("could not read request body: {err}"),
                ))
            }
        }
        Err(_) => Err(Response::error(
            StatusCode::REQUEST_TIMEOUT,
            "body_timeout",
            &format!("request body not received within {:?}", config.read_timeout),
        )),
    }
}

fn builtin(
    config: &ServerConfig,
    metrics: &Metrics,
    method: &Method,
    path: &str,
) -> Option<Response> {
    if *method != Method::GET {
        return None;
    }
    match path {
        "/health" if config.built_in_health => Some(Response::json_raw(
            StatusCode::OK,
            Bytes::from_static(br#"{"ok":true,"status":"ok"}"#),
        )),
        "/metrics" if config.built_in_metrics => Some(Response::json_raw(
            StatusCode::OK,
            metrics.snapshot().to_json(),
        )),
        _ => None,
    }
}

fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return false;
    };
    let Ok(raw) = value.to_str() else {
        return false;
    };
    let Some((scheme, presented)) = raw.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("bearer")
        && constant_time_eq(presented.as_bytes(), token.as_bytes())
}

/// Compare without early exit. Length is compared first because the algorithm
/// itself cannot hide it; the token *content* never short-circuits.
fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

/// Applies `idle` to reads and `write_timeout` to writes, so an idle keep-alive
/// socket dies even though hyper has no keep-alive timer of its own.
///
/// While a request/response is in flight (`in_flight`), `idle` is suppressed:
/// hyper polls the read side during a handler or a streaming body only to watch
/// for client disconnect, so arming `idle` there would kill any handler or SSE
/// stream that outlives `idle_timeout`. Body reads are already bounded by
/// `read_body`'s `read_timeout`; response writes by `write_timeout`.
struct TimedIo {
    stream: TcpStream,
    idle: Duration,
    write_timeout: Duration,
    in_flight: Arc<AtomicBool>,
    read_deadline: Pin<Box<Sleep>>,
    write_deadline: Pin<Box<Sleep>>,
    read_armed: bool,
    write_armed: bool,
}

impl TimedIo {
    fn new(
        stream: TcpStream,
        idle: Duration,
        write_timeout: Duration,
        in_flight: Arc<AtomicBool>,
    ) -> Self {
        Self {
            stream,
            idle,
            write_timeout,
            in_flight,
            read_deadline: Box::pin(tokio::time::sleep(Duration::ZERO)),
            write_deadline: Box::pin(tokio::time::sleep(Duration::ZERO)),
            read_armed: false,
            write_armed: false,
        }
    }
}

impl AsyncRead for TimedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        if this.in_flight.load(Ordering::Acquire) {
            // A handler or response body owns the connection: no idle budget.
            this.read_armed = false;
            return Pin::new(&mut this.stream).poll_read(cx, buf);
        }
        if !this.read_armed {
            this.read_deadline
                .as_mut()
                .reset(tokio::time::Instant::now() + this.idle);
            this.read_armed = true;
        }
        match Pin::new(&mut this.stream).poll_read(cx, buf) {
            Poll::Ready(result) => {
                this.read_armed = false;
                Poll::Ready(result)
            }
            Poll::Pending => {
                if this.read_deadline.as_mut().poll(cx).is_ready() {
                    this.read_armed = false;
                    Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("no data for {:?}", this.idle),
                    )))
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

impl AsyncWrite for TimedIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        if !this.write_armed {
            this.write_deadline
                .as_mut()
                .reset(tokio::time::Instant::now() + this.write_timeout);
            this.write_armed = true;
        }
        match Pin::new(&mut this.stream).poll_write(cx, buf) {
            Poll::Ready(result) => {
                this.write_armed = false;
                Poll::Ready(result)
            }
            Poll::Pending => {
                if this.write_deadline.as_mut().poll(cx).is_ready() {
                    this.write_armed = false;
                    Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("write blocked for {:?}", this.write_timeout),
                    )))
                } else {
                    Poll::Pending
                }
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().stream).poll_shutdown(cx)
    }
}

fn log_info(config: &ServerConfig, message: &str) {
    log(config, nlogger::Level::Info, message);
}

fn log_warn(config: &ServerConfig, message: &str) {
    log(config, nlogger::Level::Warn, message);
}

fn log_error(config: &ServerConfig, message: &str) {
    log(config, nlogger::Level::Error, message);
}

fn log_debug(config: &ServerConfig, message: &str) {
    log(config, nlogger::Level::Debug, message);
}

fn log(config: &ServerConfig, level: nlogger::Level, message: &str) {
    if let Some(logger) = &config.logger {
        logger.log(level, "nhttp", message, None);
    }
}
