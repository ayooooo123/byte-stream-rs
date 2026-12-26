//! HTTP Range server for blobs, link- and response-compatible with PearTube's
//! `src/blob-server.js`: `/?key=<id>&blob=<z32 blob id>&type=<mime>&token=<t>`.
//!
//! A request is registered before it opens, with a request bag and an abort
//! signal, then served by its own task: the task owns the core session and the
//! download window and feeds hyper frames through a bounded channel. Aborting
//! cancels the bag and that task, so the session and window die even when the
//! client stopped reading and hyper never polls the body again.
//!
//! Not ported: `anyPort` fallback (callers bind), `resolve` returning only a
//! key (the resolver hands back an open session).

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::{ByteStream, StreamOptions};
use bytes::Bytes;
use futures_util::stream::unfold;
use http_body_util::{BodyExt, Empty, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{self, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyperblobs::BlobId;
use hypercore::{CoreError, RequestBag, Session};
use hypercore_id_encoding::z32;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};

/// PearTube's default window: 96 MiB ahead of the HTTP cursor.
pub const DEFAULT_WINDOW_BYTES: u64 = 96 * 1024 * 1024;

/// Four 512 KiB PearTube blocks match the JS stream's 2 MiB high-water mark.
const FRAMES: usize = 4;

/// What a resolver hands back for a requested key.
pub struct Resolved {
    /// Keeps the core open for the whole request; its active flag decides
    /// whether the response prefetches.
    pub session: Session,
}

pub type ResolveFuture = Pin<Box<dyn Future<Output = Option<Resolved>> + Send>>;
pub type Resolve = Arc<dyn Fn([u8; 32]) -> ResolveFuture + Send + Sync>;

pub struct ServerOptions {
    /// Required `token=` query value; `None` serves without one.
    pub token: Option<String>,
    pub window_bytes: u64,
    pub header_timeout: Duration,
}

impl Default for ServerOptions {
    /// A fresh random 32-byte hex token, the JS default.
    fn default() -> Self {
        let bytes: [u8; 32] = rand::random();
        Self {
            token: Some(hex(&bytes)),
            window_bytes: DEFAULT_WINDOW_BYTES,
            header_timeout: Duration::from_secs(60),
        }
    }
}

/// One registered request: everything needed to cut it off without a poll.
struct Active {
    key: [u8; 32],
    bag: RequestBag,
    abort: Option<oneshot::Sender<()>>,
    // Opening the stream, then pumping it: the task whose abort drops both.
    task: Option<JoinHandle<()>>,
}

impl Active {
    /// Cancels every core request the stream waits on, ends an `open` still
    /// seeking, and drops the stream's session and window.
    fn stop(&mut self) {
        self.bag.destroy("stream aborted");
        if let Some(abort) = self.abort.take() {
            let _ = abort.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Removes a request and cuts it off, in whatever state it reached.
fn unregister(shared: &Shared, id: u64) {
    if let Some(mut a) = shared.streams.lock().unwrap().remove(&id) {
        a.stop();
    }
}

struct Shared {
    token: Option<String>,
    window_bytes: u64,
    header_timeout: Duration,
    resolve: Resolve,
    next: AtomicU64,
    streams: Mutex<HashMap<u64, Active>>,
    progress: Mutex<HashMap<[u8; 32], u64>>,
    /// JS `suspended`: requests get 503, also one still resolving when the suspend began.
    suspended: AtomicBool,
    /// Test-only pause between a request's last suspension check and its registration.
    #[cfg(test)]
    register_gate: Mutex<Option<RegisterGate>>,
}

/// Test-only pause point; see `Shared::register_gate`.
#[cfg(test)]
type RegisterGate = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

pub struct BlobServer {
    shared: Arc<Shared>,
    addr: SocketAddr,
    accept: tokio::task::JoinHandle<()>,
}

impl BlobServer {
    pub async fn bind(addr: SocketAddr, opts: ServerOptions, resolve: Resolve) -> io::Result<Self> {
        #[cfg(target_os = "macos")]
        let listener = {
            let socket = if addr.is_ipv4() {
                tokio::net::TcpSocket::new_v4()?
            } else {
                tokio::net::TcpSocket::new_v6()?
            };
            socket.set_reuseaddr(true)?;
            // One video block fits without repeated partial writes on loopback.
            socket.set_send_buffer_size(512 * 1024)?;
            socket.bind(addr)?;
            socket.listen(1024)?
        };
        #[cfg(not(target_os = "macos"))]
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let shared = Arc::new(Shared {
            token: opts.token,
            window_bytes: opts.window_bytes,
            header_timeout: opts.header_timeout,
            resolve,
            next: AtomicU64::new(0),
            streams: Mutex::new(HashMap::new()),
            progress: Mutex::new(HashMap::new()),
            suspended: AtomicBool::new(false),
            #[cfg(test)]
            register_gate: Mutex::new(None),
        });
        let accept = tokio::spawn(accept_loop(listener, shared.clone()));
        Ok(Self {
            shared,
            addr,
            accept,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn token(&self) -> Option<&str> {
        self.shared.token.as_deref()
    }

    /// `http://host:port/?key=…&blob=…&type=…&token=…`, as `getLink` builds it.
    pub fn link(&self, key: &[u8; 32], blob: &BlobId, mime: &str) -> String {
        let tok = self
            .token()
            .map(|t| format!("&token={t}"))
            .unwrap_or_default();
        format!(
            "http://{}/?key={}&blob={}&type={}{tok}",
            self.addr,
            hypercore_id_encoding::encode(key),
            z32::encode(&compact_encoding::encode(blob)),
            percent_encode(mime),
        )
    }

    /// Responses currently streaming a body.
    pub fn active_streams(&self) -> usize {
        self.shared.streams.lock().unwrap().len()
    }

    /// Keys with a body in flight: a cache must not evict these.
    pub fn streaming_keys(&self) -> HashSet<[u8; 32]> {
        let streams = self.shared.streams.lock().unwrap();
        streams.values().map(|a| a.key).collect()
    }

    /// Farthest byte served per key.
    pub fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        self.shared.progress.lock().unwrap().clone()
    }

    /// Cuts streams (of `only`, or all but `except`) off at once, e.g.
    /// before their blocks are cleared. Their requests are cancelled and their
    /// sessions and windows dropped immediately; the sockets stay open.
    pub fn abort_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        let mut streams = self.shared.streams.lock().unwrap();
        streams.retain(|_, a| {
            if only.is_some_and(|k| k != a.key) || except == Some(a.key) {
                return true;
            }
            a.stop();
            false
        });
    }

    /// JS `suspend()` / `resume()`: while suspended every request, also one whose key was still
    /// resolving when the suspend began, gets `503 Service Unavailable` instead of a stream.
    pub fn set_suspended(&self, suspended: bool) {
        // Ordered with stream registration under the same lock: a suspend that takes
        // the lock before a request registers makes that request refuse to start.
        let _streams = self.shared.streams.lock().unwrap();
        self.shared.suspended.store(suspended, Ordering::SeqCst);
    }

    /// Stops accepting, drops every connection and stream.
    pub async fn close(self) {
        self.abort_streams(None, None);
        self.accept.abort();
        let _ = self.accept.await;
    }
}

async fn accept_loop(listener: TcpListener, shared: Arc<Shared>) {
    // Dropped with the accept task on close, aborting every connection.
    let mut conns = JoinSet::new();
    let permits = Arc::new(Semaphore::new(256));
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((sock, _)) = accepted else { continue };
                let Ok(permit) = permits.clone().acquire_owned().await else { return };
                let _ = sock.set_nodelay(true);
                let shared = shared.clone();
                let header_timeout = shared.header_timeout;
                conns.spawn(async move {
                    let _permit = permit;
                    let svc = hyper::service::service_fn(move |req| {
                        let shared = shared.clone();
                        async move { Ok::<_, Infallible>(handle(shared, req).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(header_timeout)
                        .serve_connection(TokioIo::new(sock), svc)
                        .await;
                });
            }
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
        }
    }
}

type Body = UnsyncBoxBody<Bytes, io::Error>;

fn empty(status: StatusCode) -> Response<Body> {
    let mut res = Response::new(Empty::new().map_err(|e| match e {}).boxed_unsync());
    *res.status_mut() = status;
    res
}

fn cors(mut res: Response<Body>) -> Response<Body> {
    let h = res.headers_mut();
    h.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Range, If-Range"),
    );
    h.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("Accept-Ranges, Content-Length, Content-Range"),
    );
    res
}

struct Query {
    key: [u8; 32],
    blob: BlobId,
    mime: String,
    token: Option<String>,
}

fn decode_query(uri: &hyper::Uri) -> Option<Query> {
    let (mut key, mut blob, mut token) = (None, None, None);
    let mut mime = "application/octet-stream".to_owned();
    for part in uri.query()?.split('&') {
        if let Some(v) = part.strip_prefix("token=") {
            token = Some(v.to_owned());
        } else if let Some(v) = part.strip_prefix("key=") {
            key = Some(hypercore_id_encoding::decode(v).ok()?);
        } else if let Some(v) = part.strip_prefix("blob=") {
            blob = Some(compact_encoding::decode::<BlobId>(z32::decode(v).ok()?).ok()?);
        } else if let Some(v) = part.strip_prefix("type=") {
            mime = percent_decode(v)?;
        }
    }
    Some(Query {
        key: key?,
        blob: blob?,
        mime,
        token,
    })
}

enum RangeSpec {
    Suffix(u64),
    From(u64, Option<u64>),
    Invalid,
}

/// Same grammar as the JS `parseRange`: one `bytes=a-b` range or nothing.
fn parse_range(raw: &str) -> Option<RangeSpec> {
    let spec = raw.strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    if b.contains('-')
        || !a.bytes().all(|c| c.is_ascii_digit())
        || !b.bytes().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let num = |s: &str| s.parse::<u64>().unwrap_or(u64::MAX);
    match (a.is_empty(), b.is_empty()) {
        (true, true) => None,
        (true, false) => Some(match num(b) {
            0 => RangeSpec::Invalid,
            n => RangeSpec::Suffix(n),
        }),
        (false, _) => Some(RangeSpec::From(num(a), (!b.is_empty()).then(|| num(b)))),
    }
}

async fn handle(shared: Arc<Shared>, req: Request<Incoming>) -> Response<Body> {
    let head = match *req.method() {
        Method::OPTIONS => return cors(empty(StatusCode::NO_CONTENT)),
        Method::GET => false,
        Method::HEAD => true,
        _ => return cors(empty(StatusCode::METHOD_NOT_ALLOWED)),
    };
    let q = match decode_query(req.uri()) {
        Some(q)
            if shared.token.is_none() || token_eq(q.token.as_deref(), shared.token.as_deref()) =>
        {
            q
        }
        _ => return cors(empty(StatusCode::NOT_FOUND)),
    };
    let range = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_range);
    if shared.suspended.load(Ordering::SeqCst) {
        return cors(empty(StatusCode::SERVICE_UNAVAILABLE));
    }
    let resolved = (shared.resolve)(q.key).await;
    // The node may have suspended while the key resolved: its store is closing, so no stream.
    if shared.suspended.load(Ordering::SeqCst) {
        return cors(empty(StatusCode::SERVICE_UNAVAILABLE));
    }
    let Some(resolved) = resolved else {
        return cors(empty(StatusCode::NOT_FOUND));
    };
    cors(serve(shared, q, range, head, resolved).await)
}

async fn serve(
    shared: Arc<Shared>,
    q: Query,
    range: Option<RangeSpec>,
    head: bool,
    resolved: Resolved,
) -> Response<Body> {
    if q.blob.fits(resolved.session.core()).is_err() {
        return empty(StatusCode::RANGE_NOT_SATISFIABLE);
    }
    let total = q.blob.byte_length;
    let unsatisfiable = || {
        let mut res = empty(StatusCode::RANGE_NOT_SATISFIABLE);
        res.headers_mut()
            .insert(header::CONTENT_RANGE, hv(format!("bytes */{total}")));
        res
    };
    let (start, length, status) = match range {
        None => (0, total, StatusCode::OK),
        Some(_) if total == 0 => return unsatisfiable(),
        Some(RangeSpec::Invalid) => return unsatisfiable(),
        Some(RangeSpec::Suffix(n)) => (
            total.saturating_sub(n),
            n.min(total),
            StatusCode::PARTIAL_CONTENT,
        ),
        Some(RangeSpec::From(s, e)) => {
            let end = e.map_or(total - 1, |e| e.min(total - 1));
            if s >= total || s > end {
                return unsatisfiable();
            }
            (s, end - s + 1, StatusCode::PARTIAL_CONTENT)
        }
    };

    let body = if head || length == 0 {
        Empty::new().map_err(|e| match e {}).boxed_unsync()
    } else {
        let active = resolved.session.is_active();
        let window_bytes = if active && q.blob.block_length > 0 {
            shared.window_bytes
        } else {
            0
        };
        let opts = StreamOptions {
            start,
            length: Some(length),
            window_bytes,
            active,
        };
        // Registered before the stream opens, so an abort reaches a request
        // still waiting for peers inside `open`: `stop` aborts the opening task.
        let id = shared.next.fetch_add(1, Ordering::Relaxed);
        let bag = RequestBag::new();
        let (abort, mut aborted) = oneshot::channel();
        let (opened_tx, opened_rx) = oneshot::channel();
        let core = resolved.session.core().clone();
        #[cfg(test)]
        {
            let gate = shared.register_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate().await;
            }
        }
        // Register under the same lock that `set_suspended` and `abort_streams` take,
        // re-checking suspension inside it: a suspend that completed before this point
        // cannot be followed by a new stream against the closing store.
        {
            let mut streams = shared.streams.lock().unwrap();
            if shared.suspended.load(Ordering::SeqCst) {
                return empty(StatusCode::SERVICE_UNAVAILABLE);
            }
            let opening = tokio::spawn({
                let bag = bag.clone();
                async move {
                    let _ = opened_tx.send(ByteStream::open(&core, q.blob, opts, bag).await);
                }
            });
            streams.insert(
                id,
                Active {
                    key: q.key,
                    bag,
                    abort: Some(abort),
                    task: Some(opening),
                },
            );
        }
        let mut registered = OpeningRegistered {
            shared: shared.clone(),
            id,
            active: true,
        };
        let opened = tokio::select! {
            biased;
            _ = &mut aborted => None,
            opened = opened_rx => opened.ok(),
        };
        match opened {
            Some(Ok(stream)) => {
                registered.active = false;
                body(shared, id, q.key, start, stream)
            }
            // Aborted while opening, or no such block: either way it is done.
            _ => {
                unregister(&shared, id);
                return empty(StatusCode::NOT_FOUND);
            }
        }
    };

    let mut res = Response::new(body);
    *res.status_mut() = status;
    let h = res.headers_mut();
    if status == StatusCode::PARTIAL_CONTENT {
        h.insert(
            header::CONTENT_RANGE,
            hv(format!("bytes {start}-{}/{total}", start + length - 1)),
        );
    }
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("sandbox"),
    );
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(safe_mime(&q.mime))
            .unwrap_or(HeaderValue::from_static("application/octet-stream")),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::CONTENT_LENGTH, hv(length.to_string()));
    res
}

fn hv(s: String) -> HeaderValue {
    HeaderValue::from_str(&s).expect("ascii header")
}

fn token_eq(left: Option<&str>, right: Option<&str>) -> bool {
    let (Some(left), Some(right)) = (left, right) else {
        return left.is_none() && right.is_none();
    };
    let mut diff = left.len() ^ right.len();
    for i in 0..right.len() {
        diff |= (left.as_bytes().get(i).copied().unwrap_or(0) ^ right.as_bytes()[i]) as usize;
    }
    diff == 0
}

fn safe_mime(mime: &str) -> &str {
    if mime.starts_with("video/")
        || mime.starts_with("audio/")
        || mime.starts_with("image/")
        || mime == "application/octet-stream"
    {
        mime
    } else {
        "application/octet-stream"
    }
}

/// Unregisters a request if its `serve` future is dropped while opening.
struct OpeningRegistered {
    shared: Arc<Shared>,
    id: u64,
    active: bool,
}

impl Drop for OpeningRegistered {
    fn drop(&mut self) {
        if self.active {
            unregister(&self.shared, self.id);
        }
    }
}

/// Unregisters the stream however the body ends: finished, aborted, or
/// dropped by hyper because the socket closed.
struct Registered {
    shared: Arc<Shared>,
    id: u64,
}

impl Drop for Registered {
    fn drop(&mut self) {
        unregister(&self.shared, self.id);
    }
}

fn body(shared: Arc<Shared>, id: u64, key: [u8; 32], start: u64, stream: ByteStream) -> Body {
    let (tx, rx) = mpsc::channel(FRAMES);
    let pump = tokio::spawn(pump(shared.clone(), tx, key, start, stream));
    match shared.streams.lock().unwrap().get_mut(&id) {
        Some(active) => active.task = Some(pump),
        // Aborted while opening: a body that feeds nothing must fetch nothing.
        None => {
            pump.abort();
            return Empty::new().map_err(|e| match e {}).boxed_unsync();
        }
    }
    let frames = unfold(
        (rx, Registered { shared, id }),
        |(mut rx, reg)| async move { rx.recv().await.map(|f| (f, (rx, reg))) },
    );
    StreamBody::new(frames).boxed_unsync()
}

/// Pulls the stream into the body's channel. hyper polls the body, never this:
/// aborting the task is what cancels the requests still in flight.
async fn pump(
    shared: Arc<Shared>,
    tx: mpsc::Sender<Result<Frame<Bytes>, io::Error>>,
    key: [u8; 32],
    start: u64,
    mut stream: ByteStream,
) {
    let mut served = start;
    loop {
        match stream.next().await {
            Ok(Some(chunk)) => {
                served += chunk.len() as u64;
                {
                    let mut progress = shared.progress.lock().unwrap();
                    let p = progress.entry(key).or_insert(0);
                    *p = (*p).max(served);
                }
                if tx.send(Ok(Frame::data(chunk))).await.is_err() {
                    return;
                }
            }
            Ok(None) => return,
            // Error out once: hyper then closes the connection.
            Err(e) => {
                let _ = tx.send(Err(core_err(e))).await;
                return;
            }
        }
    }
}

fn core_err(e: CoreError) -> io::Error {
    io::Error::other(e.to_string())
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn percent_encode(s: &str) -> String {
    // encodeURIComponent's unreserved set.
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn percent_decode(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            out.push(u8::from_str_radix(s.get(i + 1..i + 3)?, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_grammar_matches_js() {
        assert!(matches!(
            parse_range("bytes=0-"),
            Some(RangeSpec::From(0, None))
        ));
        assert!(matches!(
            parse_range("bytes=5-9"),
            Some(RangeSpec::From(5, Some(9)))
        ));
        assert!(matches!(
            parse_range("bytes=-7"),
            Some(RangeSpec::Suffix(7))
        ));
        assert!(matches!(parse_range("bytes=-0"), Some(RangeSpec::Invalid)));
        assert!(parse_range("bytes=-").is_none());
        assert!(parse_range("bytes=1-2,4-5").is_none());
        assert!(parse_range("items=1-2").is_none());
        assert!(parse_range("bytes=a-2").is_none());
    }

    #[test]
    fn unsafe_mime_falls_back_to_octet_stream() {
        assert_eq!(safe_mime("text/html"), "application/octet-stream");
        assert_eq!(safe_mime("video/mp4"), "video/mp4");
    }

    /// A suspend that lands after the request's last suspension check, but before it
    /// registers, must still stop it: on the old code the check and the registration were
    /// not atomic, so this request started a stream against the suspended node.
    #[tokio::test]
    async fn a_suspend_between_the_check_and_the_registration_stops_the_request() {
        use hyperblobs::Blobs;
        use hypercore::crypto::KeyPair;
        use hypercore::storage::Store;
        use hypercore::{Core, CoreOptions};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpStream;
        use tokio::sync::Notify;
        use tokio::time::timeout;

        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let core = Core::open(
            &store,
            CoreOptions {
                key_pair: Some(KeyPair::from_seed(&[9; 32])),
                ..Default::default()
            },
        )
        .unwrap();
        let blob = Blobs::new(core.clone(), 4096)
            .put(&vec![7u8; 3 * 4096])
            .await
            .unwrap();
        let key = *core.key();
        let resolve: Resolve = {
            let core = core.clone();
            Arc::new(move |k| {
                let session = (k == key).then(|| core.session(true));
                Box::pin(async move { session.map(|session| Resolved { session }) })
            })
        };
        let server = BlobServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            ServerOptions::default(),
            resolve,
        )
        .await
        .unwrap();

        let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let gate: RegisterGate = {
            let (entered, release) = (entered.clone(), release.clone());
            Arc::new(move || {
                let (entered, release) = (entered.clone(), release.clone());
                let paused: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                    entered.notify_one();
                    release.notified().await;
                });
                paused
            })
        };
        *server.shared.register_gate.lock().unwrap() = Some(gate);

        let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
        let url = server.link(&key, &blob, "video/mp4");
        let path = url
            .strip_prefix(&format!("http://{}", server.local_addr()))
            .unwrap();
        client
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
            .await
            .unwrap();
        // The request is now past its last suspension check, before it registers.
        timeout(Duration::from_secs(2), entered.notified())
            .await
            .unwrap();
        server.set_suspended(true);
        server.abort_streams(None, None);
        release.notify_one();

        let mut reader = BufReader::new(client);
        let mut status = String::new();
        timeout(Duration::from_secs(2), reader.read_line(&mut status))
            .await
            .unwrap()
            .unwrap();
        assert!(
            status.starts_with("HTTP/1.1 503"),
            "a suspended node served the request: {status}"
        );
        server.close().await;
    }
}
