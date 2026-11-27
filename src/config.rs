use std::time::Duration;

/// Everything the transport needs to run safely. Invalid combinations are
/// rejected at bind time, never papered over at request time.
#[derive(Clone)]
pub struct ServerConfig {
    /// Listen address, e.g. `"127.0.0.1"` or `"0.0.0.0"`.
    pub bind: String,
    /// `0` asks the OS for an ephemeral port; read `BoundServer::local_addr`.
    pub port: u16,
    /// When set, every non-exempt request needs `Authorization: Bearer <token>`.
    pub token: Option<String>,
    /// Paths served without auth (exact match, raw path).
    pub auth_exempt_paths: Vec<String>,
    /// Connection cap. Rejections answer `503`, they never queue.
    pub max_connections: usize,
    /// Body cap for buffered routes; overflow answers `413`. Streaming routes
    /// bypass it — their handler enforces its own cap.
    pub max_body_bytes: usize,
    /// Bound on the request head and on a buffered body read. Streaming routes
    /// own their read policy.
    pub read_timeout: Duration,
    /// A connection with no bytes flowing for this long is closed.
    pub idle_timeout: Duration,
    /// Bound on writing a response.
    pub write_timeout: Duration,
    /// In-flight requests get at most this long to finish during shutdown.
    pub shutdown_drain_timeout: Duration,
    pub logger: Option<nlogger::Logger>,
    /// Serve `GET /health` when no route claims it.
    pub built_in_health: bool,
    /// Serve `GET /metrics` when no route claims it.
    pub built_in_metrics: bool,
}

impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerConfig")
            .field("bind", &self.bind)
            .field("port", &self.port)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("auth_exempt_paths", &self.auth_exempt_paths)
            .field("max_connections", &self.max_connections)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("read_timeout", &self.read_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("shutdown_drain_timeout", &self.shutdown_drain_timeout)
            .field("logger", &self.logger.as_ref().map(|_| "<logger>"))
            .field("built_in_health", &self.built_in_health)
            .field("built_in_metrics", &self.built_in_metrics)
            .finish()
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1".to_string(),
            port: 0,
            token: None,
            auth_exempt_paths: vec!["/health".to_string(), "/metrics".to_string()],
            max_connections: 1024,
            max_body_bytes: 64 * 1024 * 1024,
            read_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(30),
            shutdown_drain_timeout: Duration::from_secs(10),
            logger: None,
            built_in_health: true,
            built_in_metrics: true,
        }
    }
}

impl ServerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.max_connections < 1 {
            return Err(format!(
                "max_connections must be >= 1, got {}",
                self.max_connections
            ));
        }
        if self.max_body_bytes < 1 {
            return Err(format!(
                "max_body_bytes must be >= 1, got {}",
                self.max_body_bytes
            ));
        }
        if self.token.as_deref() == Some("") {
            return Err("token must not be empty (use None for an open server)".to_string());
        }
        if self.read_timeout.is_zero() {
            return Err("read_timeout must be > 0".to_string());
        }
        if self.idle_timeout.is_zero() {
            return Err("idle_timeout must be > 0".to_string());
        }
        if self.write_timeout.is_zero() {
            return Err("write_timeout must be > 0".to_string());
        }
        Ok(())
    }

    pub(crate) fn is_auth_exempt(&self, path: &str) -> bool {
        self.auth_exempt_paths.iter().any(|p| p == path)
    }
}
