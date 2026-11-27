use std::fmt;

use bytes::Bytes;
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use hyper::body::{Body, Incoming, SizeHint};

/// A fully-read request. The body is already bounded by `max_body_bytes` and
/// `read_timeout` before this exists, so handlers never see a partial body.
#[derive(Debug)]
pub struct Request {
    pub method: Method,
    /// Raw path, exactly as it arrived on the wire (no percent-decoding).
    pub path: String,
    /// Raw query string without the leading `?`.
    pub query: Option<String>,
    pub headers: HeaderMap,
    /// Path parameters in pattern order. Values are raw (never decoded).
    pub params: Vec<(String, String)>,
    pub body: Bytes,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    pub fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Decoded query value: `+` becomes a space, `%XX` becomes the byte.
    pub fn query_param(&self, name: &str) -> Option<String> {
        query_param(self.query.as_deref(), name)
    }

    pub fn query_params(&self) -> Vec<(String, String)> {
        query_params(self.query.as_deref())
    }
}

/// A request whose body is read by the handler, chunk by chunk. The server
/// never buffers it, so `max_body_bytes` does not apply: enforcing a cap (and
/// reporting `413`) is the handler's job — it is the only one that knows how
/// much body its sink can take.
pub struct StreamRequest {
    pub method: Method,
    /// Raw path, exactly as it arrived on the wire (no percent-decoding).
    pub path: String,
    /// Raw query string without the leading `?`.
    pub query: Option<String>,
    pub headers: HeaderMap,
    /// Path parameters in pattern order. Values are raw (never decoded).
    pub params: Vec<(String, String)>,
    pub body: IncomingBody,
}

impl fmt::Debug for StreamRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamRequest")
            .field("method", &self.method)
            .field("path", &self.path)
            .field("query", &self.query)
            .field("headers", &self.headers)
            .field("params", &self.params)
            .field("body", &self.body)
            .finish()
    }
}

impl StreamRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    pub fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Decoded query value: `+` becomes a space, `%XX` becomes the byte.
    pub fn query_param(&self, name: &str) -> Option<String> {
        query_param(self.query.as_deref(), name)
    }

    pub fn query_params(&self) -> Vec<(String, String)> {
        query_params(self.query.as_deref())
    }
}

/// The live request body. `next_chunk` yields DATA frames only; trailers are
/// skipped and `Ok(None)` is the clean end of stream, never an error.
pub struct IncomingBody(Incoming);

impl IncomingBody {
    pub(crate) fn new(incoming: Incoming) -> Self {
        Self(incoming)
    }

    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, BodyError> {
        loop {
            match self.0.frame().await {
                None => return Ok(None),
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => return Ok(Some(data)),
                    // Trailers carry no body bytes; keep reading until data or EOF.
                    Err(_trailers) => continue,
                },
                Some(Err(err)) => return Err(BodyError(err)),
            }
        }
    }

    pub fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

impl fmt::Debug for IncomingBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IncomingBody")
            .field("size_hint", &self.size_hint())
            .finish_non_exhaustive()
    }
}

/// A transport-level failure while reading the request body (client reset,
/// malformed framing). Handlers decide whether it maps to `400`, a truncated
/// upload record, or a retry.
#[derive(Debug)]
pub struct BodyError(hyper::Error);

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "request body stream failed: {}", self.0)
    }
}

impl std::error::Error for BodyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

fn query_param(raw: Option<&str>, name: &str) -> Option<String> {
    let raw = raw?;
    raw.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if percent_decode(key) == name {
            Some(percent_decode(value))
        } else {
            None
        }
    })
}

fn query_params(raw: Option<&str>) -> Vec<(String, String)> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    raw.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

/// Query strings are client bytes, not our invariants: invalid UTF-8 after
/// decoding is carried lossily rather than dropping the parameter.
fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => match (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                (Some(hi), Some(lo)) => {
                    out.push(hi << 4 | lo);
                    i += 3;
                }
                _ => {
                    out.push(b'%');
                    i += 1;
                }
            },
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
