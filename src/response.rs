use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::header::{HeaderName, HeaderValue, CONTENT_TYPE};
use http::{HeaderMap, StatusCode};
use http_body_util::Full;
use hyper::body::{Body, Frame, SizeHint};

/// A handler's answer. Bodies are either complete buffers or a live chunk
/// stream; both travel as one `hyper::Response` body type.
pub struct Response {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub(crate) body: ResBody,
}

impl std::fmt::Debug for Response {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.status)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

impl Response {
    /// Status + body already encoded as JSON; the caller owns the encoding.
    pub fn json_raw(status: StatusCode, body: impl Into<Bytes>) -> Self {
        Self::bytes(status, "application/json", body)
    }

    pub fn bytes(status: StatusCode, content_type: &'static str, body: impl Into<Bytes>) -> Self {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        Self {
            status,
            headers,
            body: ResBody::Full(Full::new(body.into())),
        }
    }

    pub fn text(status: StatusCode, body: impl Into<Bytes>) -> Self {
        Self::bytes(status, "text/plain; charset=utf-8", body)
    }

    pub fn empty(status: StatusCode) -> Self {
        Self {
            status,
            headers: HeaderMap::new(),
            body: ResBody::Full(Full::new(Bytes::new())),
        }
    }

    /// The one error envelope every n-service uses.
    pub fn error(status: StatusCode, code: &str, message: &str) -> Self {
        let body = format!(
            "{{\"ok\":false,\"error\":{},\"message\":{}}}",
            json_string(code),
            json_string(message)
        );
        Self::json_raw(status, body)
    }

    /// `name` is a static header name; an invalid name/value is a programming
    /// error and panics rather than shipping a malformed response.
    pub fn with_header(mut self, name: &'static str, value: impl AsRef<str>) -> Self {
        let name = HeaderName::from_static(name);
        let value = HeaderValue::from_str(value.as_ref())
            .unwrap_or_else(|e| panic!("invalid header value for {name}: {e}"));
        self.headers.insert(name, value);
        self
    }

    /// Stream a body of unknown length: each `Bytes` sent on `rx` becomes one
    /// DATA frame. The receiver is the whole backpressure contract — a full
    /// channel stalls the producer, never the connection.
    pub fn stream(
        status: StatusCode,
        content_type: &'static str,
        rx: tokio::sync::mpsc::Receiver<Bytes>,
    ) -> Self {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        Self {
            status,
            headers,
            body: ResBody::Stream(StreamBody { rx }),
        }
    }

    #[cfg(feature = "sse")]
    pub fn sse(rx: tokio::sync::mpsc::Receiver<Bytes>) -> Self {
        Self::stream(StatusCode::OK, "text/event-stream", rx)
            .with_header("cache-control", "no-cache")
            .with_header("x-accel-buffering", "no")
    }

    pub(crate) fn into_hyper(self) -> hyper::Response<ResBody> {
        let mut builder = hyper::Response::builder().status(self.status);
        for (name, value) in &self.headers {
            builder = builder.header(name, value);
        }
        builder
            .body(self.body)
            .unwrap_or_else(|e| panic!("nhttp built an invalid response: {e}"))
    }
}

fn json_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    for ch in raw.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(feature = "sse")]
#[derive(Debug, Default, Clone)]
pub struct SseEvent {
    event: Option<String>,
    id: Option<String>,
    retry: Option<u64>,
    data: String,
}

#[cfg(feature = "sse")]
impl SseEvent {
    pub fn new(data: impl Into<String>) -> Self {
        Self {
            data: data.into(),
            ..Self::default()
        }
    }

    pub fn event(mut self, name: impl Into<String>) -> Self {
        self.event = Some(name.into());
        self
    }

    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    pub fn retry(mut self, millis: u64) -> Self {
        self.retry = Some(millis);
        self
    }

    /// The exact bytes to send on the channel, framed per the SSE wire format.
    pub fn encode(&self) -> Bytes {
        let mut frame = String::new();
        if let Some(event) = &self.event {
            frame.push_str("event: ");
            frame.push_str(event);
            frame.push('\n');
        }
        if let Some(id) = &self.id {
            frame.push_str("id: ");
            frame.push_str(id);
            frame.push('\n');
        }
        if let Some(retry) = self.retry {
            frame.push_str(&format!("retry: {retry}\n"));
        }
        for line in self.data.split('\n') {
            frame.push_str("data: ");
            frame.push_str(line);
            frame.push('\n');
        }
        frame.push('\n');
        Bytes::from(frame)
    }
}

pub(crate) enum ResBody {
    Full(Full<Bytes>),
    Stream(StreamBody),
}

impl Body for ResBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        match self.get_mut() {
            ResBody::Full(full) => match Pin::new(full).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
                // `Full` is infallible; a frame error can never exist.
                Poll::Ready(Some(Err(never))) => match never {},
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
            ResBody::Stream(stream) => Pin::new(stream).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            ResBody::Full(full) => full.is_end_stream(),
            ResBody::Stream(_) => false,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            ResBody::Full(full) => full.size_hint(),
            ResBody::Stream(_) => SizeHint::default(),
        }
    }
}

pub(crate) struct StreamBody {
    rx: tokio::sync::mpsc::Receiver<Bytes>,
}

impl Body for StreamBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
