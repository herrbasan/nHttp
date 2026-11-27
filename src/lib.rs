//! Lean HTTP/1.1 transport core for the nTeligence Rust stack.
//!
//! Built directly on `tokio` + `hyper` 1.x — no `axum`, no `tower`. One router,
//! one request type, one response type, and the four gates a shared transport
//! must pass: no idle starvation, clean backpressure, slow-loris reaping, and
//! graceful drain.

mod config;
mod metrics;
mod request;
mod response;
mod router;
mod server;

pub use config::ServerConfig;
pub use metrics::{Metrics, MetricsSnapshot};
pub use request::Request;
pub use response::Response;
#[cfg(feature = "sse")]
pub use response::SseEvent;
pub use router::{Handler, Router};
pub use server::{spawn_blocking, BoundServer, Server, ServerError};

pub use bytes::Bytes;
pub use http::{HeaderMap, HeaderValue, Method, StatusCode};
