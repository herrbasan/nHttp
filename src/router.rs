use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use http::Method;

use crate::request::Request;
use crate::response::Response;

type BoxFuture = Pin<Box<dyn Future<Output = Response> + Send + 'static>>;

/// What a route holds. Implemented for every `Fn(S, Request) -> impl Future`,
/// so handlers are plain closures: `|state, req| async move { ... }`.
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

#[derive(Debug, Clone)]
enum Segment {
    Static(String),
    Param(String),
}

impl Segment {
    fn parse(raw: &str) -> Self {
        match raw.strip_prefix(':') {
            Some(name) => Self::Param(name.to_string()),
            None => Self::Static(raw.to_string()),
        }
    }
}

#[derive(Clone)]
struct Route<S> {
    method: Method,
    segments: Vec<Segment>,
    handler: Arc<dyn Handler<S>>,
}

/// Method + pattern table. Patterns use `:name` for a segment parameter.
///
/// Matching is deterministic: among all routes that fit, the one whose leftmost
/// segments are most static wins, so `/dbs/:name/files/gc` can never be stolen
/// by `/dbs/:name/files/:bucket/:filename` or by a shorter wildcard.
type RouteMatch<S> = (Arc<dyn Handler<S>>, Vec<(String, String)>);
type ScoredMatch<S> = (Vec<u8>, Vec<(String, String)>, Arc<dyn Handler<S>>);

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
        self.routes.push(Route {
            method,
            segments: pattern
                .split('/')
                .filter(|s| !s.is_empty())
                .map(Segment::parse)
                .collect(),
            handler: Arc::new(handler),
        });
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

    pub(crate) fn lookup(&self, method: &Method, path: &str) -> Option<RouteMatch<S>> {
        let request_segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        let mut best: Option<ScoredMatch<S>> = None;

        for route in &self.routes {
            if route.method != *method || route.segments.len() != request_segments.len() {
                continue;
            }
            let mut score = Vec::with_capacity(route.segments.len());
            let mut params = Vec::new();
            let mut matches = true;
            for (segment, raw) in route.segments.iter().zip(&request_segments) {
                match segment {
                    Segment::Static(expected) if expected == raw => score.push(2u8),
                    Segment::Static(_) => {
                        matches = false;
                        break;
                    }
                    Segment::Param(name) => {
                        score.push(1u8);
                        params.push((name.clone(), (*raw).to_string()));
                    }
                }
            }
            if !matches {
                continue;
            }
            // Lexicographic, leftmost-first: a static segment always beats a
            // parameter at the same position.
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
