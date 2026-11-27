//! Reusable concurrency stress client for any nhttp-based service.
//!
//! Phase 1 gates on nHttp itself; Phase 2 reuses it against live daemons
//! (`ndb serve`, `nvdb serve`) to prove the shared transport holds under real
//! workloads.
//!
//! ```text
//! cargo run --release --example http_concurrency_stress -- \
//!     --url http://127.0.0.1:8089/health --idle 100 --active 20 --iters 50 --burst 200
//! ```
//!
//! `--idle` sockets complete one keep-alive request and then hold the
//! connection open (the starvation trap). `--active` clients each send
//! `--iters` keep-alive requests and contribute p50/p99 latency. `--burst`
//! opens that many connections at once and reports how many were answered 503 —
//! which is the correct answer at the connection cap.

use std::io;
use std::net::SocketAddr;
use std::process::exit;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct Args {
    url: String,
    idle: usize,
    active: usize,
    iters: usize,
    burst: usize,
    token: Option<String>,
    timeout: Duration,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            url: "http://127.0.0.1:8080/health".to_string(),
            idle: 100,
            active: 20,
            iters: 50,
            burst: 0,
            token: None,
            timeout: Duration::from_secs(5),
        }
    }
}

fn parse_args() -> Args {
    let mut args = Args::default();
    let mut raw = std::env::args().skip(1);
    while let Some(flag) = raw.next() {
        let mut value = || {
            raw.next().unwrap_or_else(|| {
                eprintln!("{flag} needs a value");
                exit(2);
            })
        };
        match flag.as_str() {
            "--url" => args.url = value(),
            "--idle" => args.idle = parse_number(&value(), "--idle"),
            "--active" => args.active = parse_number(&value(), "--active"),
            "--iters" => args.iters = parse_number(&value(), "--iters"),
            "--burst" => args.burst = parse_number(&value(), "--burst"),
            "--token" => args.token = Some(value()),
            "--timeout-ms" => {
                args.timeout = Duration::from_millis(parse_number(&value(), "--timeout-ms") as u64)
            }
            "--help" | "-h" => {
                println!(
                    "http_concurrency_stress --url <url> [--idle N] [--active N] [--iters N] \
                     [--burst N] [--token TOKEN] [--timeout-ms N]"
                );
                exit(0);
            }
            other => {
                eprintln!("unknown flag {other} (use --help)");
                exit(2);
            }
        }
    }
    args
}

fn parse_number(raw: &str, flag: &str) -> usize {
    raw.parse().unwrap_or_else(|_| {
        eprintln!("{flag} expects a non-negative integer, got {raw:?}");
        exit(2);
    })
}

#[derive(Clone)]
struct Target {
    addr: SocketAddr,
    host: String,
    path: String,
}

async fn resolve(url: &str) -> Target {
    let rest = url.strip_prefix("http://").unwrap_or_else(|| {
        eprintln!("only http:// URLs are supported, got {url}");
        exit(2);
    });
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, "/"),
    };
    let authority = if authority.contains(':') {
        authority.to_string()
    } else {
        format!("{authority}:80")
    };
    let addr = tokio::net::lookup_host(&authority)
        .await
        .unwrap_or_else(|err| {
            eprintln!("cannot resolve {authority}: {err}");
            exit(2);
        })
        .next()
        .unwrap_or_else(|| {
            eprintln!("{authority} resolved to no addresses");
            exit(2);
        });
    Target {
        addr,
        host: authority,
        path: path.to_string(),
    }
}

struct Session {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Session {
    async fn open(addr: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            buf: Vec::new(),
        })
    }

    async fn get(&mut self, target: &Target, token: Option<&str>) -> io::Result<u16> {
        let auth = token
            .map(|value| format!("authorization: Bearer {value}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "GET {} HTTP/1.1\r\nhost: {}\r\n{auth}\r\n",
            target.path, target.host
        );
        self.stream.write_all(request.as_bytes()).await?;

        loop {
            if let Some(head_end) = find(&self.buf, b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&self.buf[..head_end]).into_owned();
                let mut lines = head.split("\r\n");
                let status = lines
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|code| code.parse::<u16>().ok())
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, format!("bad status in {head}"))
                    })?;
                let content_length = lines
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                let body_start = head_end + 4;
                if self.buf.len() >= body_start + content_length {
                    self.buf.drain(..body_start + content_length);
                    return Ok(status);
                }
            }
            let mut chunk = [0u8; 8192];
            let read = self.stream.read(&mut chunk).await?;
            if read == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "closed"));
            }
            self.buf.extend_from_slice(&chunk[..read]);
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn percentile(samples: &mut [u128], fraction: f64) -> u128 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let index = ((samples.len() as f64) * fraction).ceil() as usize;
    samples[index.clamp(1, samples.len()) - 1]
}

fn micros_to_ms(value: u128) -> f64 {
    value as f64 / 1000.0
}

struct Outcome {
    statuses: std::collections::BTreeMap<u16, usize>,
    errors: usize,
    latencies: Vec<u128>,
}

impl Outcome {
    fn new() -> Self {
        Self {
            statuses: std::collections::BTreeMap::new(),
            errors: 0,
            latencies: Vec::new(),
        }
    }

    fn record(&mut self, status: u16, latency: u128) {
        *self.statuses.entry(status).or_insert(0) += 1;
        self.latencies.push(latency);
    }

    fn report(&mut self, label: &str) {
        let p50 = percentile(&mut self.latencies, 0.50);
        let p99 = percentile(&mut self.latencies, 0.99);
        let max = self.latencies.iter().copied().max().unwrap_or(0);
        println!(
            "{label}: {} requests, errors = {}, p50 = {:.3}ms, p99 = {:.3}ms, max = {:.3}ms",
            self.latencies.len(),
            self.errors,
            micros_to_ms(p50),
            micros_to_ms(p99),
            micros_to_ms(max)
        );
        println!("  statuses: {:?}", self.statuses);
    }
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    let target = resolve(&args.url).await;
    println!(
        "target {} (host {}, path {}) idle={} active={} iters={} burst={} timeout={:?}",
        target.addr,
        target.host,
        target.path,
        args.idle,
        args.active,
        args.iters,
        args.burst,
        args.timeout
    );

    let mut failures = 0usize;

    // Idle sockets: one request, then hold the connection open.
    let mut idle_sessions = Vec::new();
    for _ in 0..args.idle {
        let mut session = match Session::open(target.addr).await {
            Ok(session) => session,
            Err(err) => {
                eprintln!("idle connect failed: {err}");
                exit(1);
            }
        };
        let token = args.token.as_deref();
        match tokio::time::timeout(args.timeout, session.get(&target, token)).await {
            Ok(Ok(200..=299)) => idle_sessions.push(session),
            Ok(Ok(status)) => {
                eprintln!("idle warm-up returned {status}");
                failures += 1;
            }
            Ok(Err(err)) => {
                eprintln!("idle warm-up failed: {err}");
                failures += 1;
            }
            Err(_) => {
                eprintln!("idle warm-up timed out");
                failures += 1;
            }
        }
    }
    println!("holding {} idle keep-alive sockets", idle_sessions.len());

    // Active clients: keep-alive request loops with latency sampling.
    let mut tasks = Vec::new();
    for _ in 0..args.active {
        let target = target.clone();
        let token = args.token.clone();
        let iters = args.iters;
        let timeout = args.timeout;
        tasks.push(tokio::spawn(async move {
            let mut outcome = Outcome::new();
            let mut session = match Session::open(target.addr).await {
                Ok(session) => session,
                Err(err) => {
                    outcome.errors += iters;
                    eprintln!("active connect failed: {err}");
                    return outcome;
                }
            };
            for _ in 0..iters {
                let started = Instant::now();
                match tokio::time::timeout(timeout, session.get(&target, token.as_deref())).await {
                    Ok(Ok(status)) => outcome.record(status, started.elapsed().as_micros()),
                    Ok(Err(err)) => {
                        outcome.errors += 1;
                        eprintln!("request failed: {err}");
                    }
                    Err(_) => {
                        outcome.errors += 1;
                        eprintln!("request timed out");
                    }
                }
            }
            outcome
        }));
    }
    let mut active = Outcome::new();
    for task in tasks {
        let outcome = task.await.expect("client task panicked");
        active.errors += outcome.errors;
        active.latencies.extend(outcome.latencies);
        for (status, count) in outcome.statuses {
            *active.statuses.entry(status).or_insert(0) += count;
        }
    }
    active.report("active");
    failures += active.errors;
    failures += active
        .statuses
        .iter()
        .filter(|(status, _)| !(200u16..300u16).contains(status))
        .map(|(_, count)| *count)
        .sum::<usize>();

    // Burst: many simultaneous connections; 503 is the correct answer at the cap.
    if args.burst > 0 {
        let mut tasks = Vec::new();
        for _ in 0..args.burst {
            let target = target.clone();
            let token = args.token.clone();
            let timeout = args.timeout;
            tasks.push(tokio::spawn(async move {
                let started = Instant::now();
                let mut outcome = Outcome::new();
                let result = async {
                    let mut session = Session::open(target.addr).await?;
                    session.get(&target, token.as_deref()).await
                };
                match tokio::time::timeout(timeout, result).await {
                    Ok(Ok(status)) => outcome.record(status, started.elapsed().as_micros()),
                    Ok(Err(err)) => {
                        outcome.errors += 1;
                        eprintln!("burst request failed: {err}");
                    }
                    Err(_) => {
                        outcome.errors += 1;
                        eprintln!("burst request timed out");
                    }
                }
                outcome
            }));
        }
        let mut burst = Outcome::new();
        for task in tasks {
            let outcome = task.await.expect("burst task panicked");
            burst.errors += outcome.errors;
            burst.latencies.extend(outcome.latencies);
            for (status, count) in outcome.statuses {
                *burst.statuses.entry(status).or_insert(0) += count;
            }
        }
        burst.report("burst");
        let unexpected = burst
            .statuses
            .iter()
            .filter(|(status, _)| !matches!(**status, 200..=299 | 503))
            .map(|(_, count)| *count)
            .sum::<usize>();
        failures += unexpected + burst.errors;
        println!(
            "burst rejections: {} (503 is the designed answer when the cap is reached)",
            burst.statuses.get(&503).copied().unwrap_or(0)
        );
    }

    drop(idle_sessions);
    if failures == 0 {
        println!("PASS");
    } else {
        println!("FAIL ({failures} failures)");
        exit(1);
    }
}
