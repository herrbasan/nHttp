use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;

/// Live server counters. Every field is an atomic read on demand, so a snapshot
/// never blocks request handling.
#[derive(Debug)]
pub struct Metrics {
    active_connections: AtomicU64,
    total_requests: AtomicU64,
    rejected_503: AtomicU64,
    status_2xx: AtomicU64,
    status_4xx: AtomicU64,
    status_5xx: AtomicU64,
    started: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub active_connections: u64,
    pub total_requests: u64,
    pub rejected_503: u64,
    pub status_2xx: u64,
    pub status_4xx: u64,
    pub status_5xx: u64,
    pub uptime_ms: u64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            active_connections: AtomicU64::new(0),
            total_requests: AtomicU64::new(0),
            rejected_503: AtomicU64::new(0),
            status_2xx: AtomicU64::new(0),
            status_4xx: AtomicU64::new(0),
            status_5xx: AtomicU64::new(0),
            started: Instant::now(),
        }
    }

    pub(crate) fn connection_opened(&self) {
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn connection_closed(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn request_started(&self) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn rejected(&self) {
        self.rejected_503.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_status(&self, status: http::StatusCode) {
        let counter = match status.as_u16() / 100 {
            2 => &self.status_2xx,
            4 => &self.status_4xx,
            5 => &self.status_5xx,
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            active_connections: self.active_connections.load(Ordering::Relaxed),
            total_requests: self.total_requests.load(Ordering::Relaxed),
            rejected_503: self.rejected_503.load(Ordering::Relaxed),
            status_2xx: self.status_2xx.load(Ordering::Relaxed),
            status_4xx: self.status_4xx.load(Ordering::Relaxed),
            status_5xx: self.status_5xx.load(Ordering::Relaxed),
            uptime_ms: self.started.elapsed().as_millis() as u64,
        }
    }
}

impl MetricsSnapshot {
    pub fn to_json(&self) -> Bytes {
        Bytes::from(format!(
            concat!(
                "{{\"active_connections\":{},\"total_requests\":{},\"rejected_503\":{},",
                "\"status_2xx\":{},\"status_4xx\":{},\"status_5xx\":{},\"uptime_ms\":{}}}"
            ),
            self.active_connections,
            self.total_requests,
            self.rejected_503,
            self.status_2xx,
            self.status_4xx,
            self.status_5xx,
            self.uptime_ms,
        ))
    }
}
