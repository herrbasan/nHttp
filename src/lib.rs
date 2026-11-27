//! Lean HTTP/1.1 transport core for the nTeligence Rust stack.
//!
//! Built directly on `tokio` + `hyper` 1.x — no `axum`, no `tower`. One router,
//! one request type, one response type, and the four gates a shared transport
//! must pass: no idle starvation, clean backpressure, slow-loris reaping, and
//! graceful drain.
//!
//! Bodies move in both directions without buffering when a route asks for it:
//! [`Response::stream`] pushes a chunk stream out, and
//! [`Router::route_stream`]/[`Router::post_stream`]/[`Router::put_stream`] hand
//! the request body to the handler as [`StreamRequest`] with an
//! [`IncomingBody`].

mod config;
mod metrics;
mod request;
mod response;
mod router;
mod server;

pub use config::ServerConfig;
pub use metrics::{Metrics, MetricsSnapshot};
pub use request::{BodyError, IncomingBody, Request, StreamRequest};
pub use response::Response;
#[cfg(feature = "sse")]
pub use response::SseEvent;
pub use router::{Handler, Router, StreamHandler};
pub use server::{spawn_blocking, BoundServer, Server, ServerError};

pub use bytes::Bytes;
pub use http::{HeaderMap, HeaderValue, Method, StatusCode};
