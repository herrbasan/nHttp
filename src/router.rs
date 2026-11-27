use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use http::Method;

use crate::request::{Request, StreamRequest};
use crate::response::Response;

type BoxFuture = Pin<Box<dyn Future<Output = Response> + Send + 'static>>;

/// What a buffered route holds. Implemented for every
/// `Fn(S, Request) -> impl Future`, so handlers are plain closures:
/// `|state, req| async move { ... }`.
pub trait Handler<S>: Send + Sync + 'static {
    fn call(&self, state: S, request: Request) -> BoxFuture;
}

impl<S, F, Fut> Handler<S> for F
where
    S: 'static,
    F: Fn(S, Request) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    fn call(&self, state: S, request: Request) -> BoxFuture {
        Box::pin(self(state, request))
    }
}

/// What a streaming route holds. Implemented for every
/// `Fn(S, StreamRequest) -> impl Future`. The body is never buffered by the
/// server; the handler reads it chunk by chunk and owns its own cap.
pub trait StreamHandler<S>: Send + Sync + 'static {
    fn call(&self, state: S, request: StreamRequest) -> BoxFuture;
}

impl<S, F, Fut> StreamHandler<S> for F
where
    S: 'static,
    F: Fn(S, StreamRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    fn call(&self, state: S, request: StreamRequest) -> BoxFuture {
        Box::pin(self(state, request))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Static(String),
    Param(String),
    Wildcard(String),
}

impl Segment {
    fn parse(raw: &str) -> Self {
        match raw.strip_prefix(':') {
            Some(name) => Self::Param(name.to_string()),
            None => Self::Static(raw.to_string()),
        }
    }
}

/// Which contract the matched route expects. A streaming route is handed the
/// body unread; a buffered route gets the body already bounded and in RAM.
#[derive(Clone)]
pub(crate) enum RouteHandler<S> {
    Buffered(Arc<dyn Handler<S>>),
    Streaming(Arc<dyn StreamHandler<S>>),
}

#[derive(Clone)]
struct Route<S> {
    method: Method,
    segments: Vec<Segment>,
    handler: RouteHandler<S>,
}

type Params = Vec<(String, String)>;
type RouteMatch<S> = (RouteHandler<S>, Params);
type ScoredMatch<S> = (Vec<u8>, Params, RouteHandler<S>);

/// Method + pattern table. Patterns use `:name` for a segment parameter and
/// `*name` for a wildcard tail that swallows one or more remaining segments.
///
/// Matching is deterministic: among all routes that fit, the one whose leftmost
/// scores are greatest wins (static = 2, param = 1, wildcard = 0), so
/// `/v1/files/gc` beats `/v1/files/:bucket`, which beats `/v1/files/*path`.
#[derive(Clone)]
pub struct Router<S: Clone + Send + Sync + 'static> {
    routes: Vec<Route<S>>,
}

impl<S: Clone + Send + Sync + 'static> Default for Router<S> {
    fn default() -> Self {
        Self { routes: Vec::new() }
    }
}

impl<S: Clone + Send + Sync + 'static> Router<S> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn route<H>(mut self, method: Method, pattern: &str, handler: H) -> Self
    where
        H: Handler<S>,
    {
        self.push(method, pattern, RouteHandler::Buffered(Arc::new(handler)));
        self
    }

    /// Register a route whose body arrives unread as [`StreamRequest`].
    /// `config.max_body_bytes` and `read_timeout` do not apply: the handler
    /// enforces its own streaming cap.
    pub fn route_stream<H>(mut self, method: Method, pattern: &str, handler: H) -> Self
    where
        H: StreamHandler<S>,
    {
        self.push(method, pattern, RouteHandler::Streaming(Arc::new(handler)));
        self
    }

    pub fn get<H: Handler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route(Method::GET, pattern, handler)
    }
    pub fn post<H: Handler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route(Method::POST, pattern, handler)
    }
    pub fn put<H: Handler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route(Method::PUT, pattern, handler)
    }
    pub fn patch<H: Handler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route(Method::PATCH, pattern, handler)
    }
    pub fn delete<H: Handler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route(Method::DELETE, pattern, handler)
    }
    pub fn options<H: Handler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route(Method::OPTIONS, pattern, handler)
    }
    pub fn head<H: Handler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route(Method::HEAD, pattern, handler)
    }

    pub fn post_stream<H: StreamHandler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route_stream(Method::POST, pattern, handler)
    }
    pub fn put_stream<H: StreamHandler<S>>(self, pattern: &str, handler: H) -> Self {
        self.route_stream(Method::PUT, pattern, handler)
    }

    fn push(&mut self, method: Method, pattern: &str, handler: RouteHandler<S>) {
        self.routes.push(Route {
            method,
            segments: compile(pattern),
            handler,
        });
    }

    pub(crate) fn lookup(&self, method: &Method, path: &str) -> Option<RouteMatch<S>> {
        let request_segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        let mut best: Option<ScoredMatch<S>> = None;

        for route in &self.routes {
            if route.method != *method {
                continue;
            }
            let Some((score, params)) = match_route(&route.segments, &request_segments) else {
                continue;
            };
            // Lexicographic, leftmost-first: a static segment always beats a
            // parameter, which always beats a wildcard at the same position.
            if best
                .as_ref()
                .map_or(true, |(current, _, _)| score > *current)
            {
                best = Some((score, params, route.handler.clone()));
            }
        }

        best.map(|(_, params, handler)| (handler, params))
    }
}

/// Compile a pattern, rejecting wildcard misuse at registration time. A pattern
/// that cannot match anything is a programming error, not a runtime condition
/// to tolerate.
fn compile(pattern: &str) -> Vec<Segment> {
    let raw: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    let mut segments = Vec::with_capacity(raw.len());
    for (index, part) in raw.iter().enumerate() {
        match part.strip_prefix('*') {
            Some(name) => {
                assert!(
                    !name.is_empty(),
                    "nhttp route pattern {pattern:?}: wildcard segment `*` needs a name"
                );
                assert!(
                    index + 1 == raw.len(),
                    "nhttp route pattern {pattern:?}: wildcard segment `*{name}` must be the final segment"
                );
                segments.push(Segment::Wildcard((*name).to_string()));
            }
            None => segments.push(Segment::parse(part)),
        }
    }
    segments
}

/// `None` when the route does not fit. A wildcard tail needs at least one
/// remaining segment; every other pattern must match the segment count exactly.
fn match_route(segments: &[Segment], request_segments: &[&str]) -> Option<(Vec<u8>, Params)> {
    let has_tail = matches!(segments.last(), Some(Segment::Wildcard(_)));
    if has_tail {
        if request_segments.len() < segments.len() {
            return None;
        }
    } else if request_segments.len() != segments.len() {
        return None;
    }

    let mut score = Vec::with_capacity(segments.len());
    let mut params = Vec::new();
    for (index, (segment, raw)) in segments.iter().zip(request_segments).enumerate() {
        match segment {
            Segment::Static(expected) => {
                if expected != raw {
                    return None;
                }
                score.push(2u8);
            }
            Segment::Param(name) => {
                score.push(1u8);
                params.push((name.clone(), (*raw).to_string()));
            }
            Segment::Wildcard(name) => {
                score.push(0u8);
                // Raw and undecoded, exactly like a `:param`, separators included.
                let tail = &request_segments[index..];
                params.push((name.clone(), tail.join("/")));
            }
        }
    }
    Some((score, params))
}
