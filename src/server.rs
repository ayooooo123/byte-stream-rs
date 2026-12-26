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
use hypercore::{Core, CoreError, RequestBag, Session};
use hypercore_id_encoding::z32;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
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
    serving: Option<[u8; 32]>,
    // Only overlapping clears occurring while this request is resolving.
    cleared: HashSet<[u8; 32]>,
    start_block: u64,
    end_block: u64,
    bag: RequestBag,
    abort: Option<oneshot::Sender<()>>,
    // Opening the stream, then pumping it: the task whose abort drops both.
    task: Option<(Core, JoinHandle<()>)>,
    draining: Option<watch::Receiver<()>>,
    // Set once the response body is handed to hyper, so the connection may be
    // closed to cut it off; before that the request still owes the client a status.
    streaming: bool,
    // Closes the request's connection when the request is aborted.
    close: Option<watch::Sender<bool>>,
}

impl Active {
    fn uses(&self, key: [u8; 32]) -> bool {
        self.key == key || self.serving == Some(key)
    }

    // A paused client never reads, so hyper would hold the socket open waiting to
    // write a body nobody takes. Closing the connection drops the body at once.
    // A request still resolving or opening has no body to cut off, and closing its
    // socket would drop the 503 it still has to send, so only a streaming body closes.
    fn close_connection(&mut self) {
        if !self.streaming {
            return;
        }
        if let Some(close) = self.close.take() {
            let _ = close.send(true);
        }
    }

    fn keep_after_clear(&mut self, key: [u8; 32]) -> bool {
        if self.uses(key) {
            return false;
        }
        if self.serving.is_none() {
            self.cleared.insert(key);
        }
        true
    }

    // Keep ownership in the registry until the worker has dropped its GETs
    // and ranges and the serving actor has processed their cancellations.
    // Disconnect, concurrent clears and dropped abort futures share this fence.
    fn drain(&mut self, shared: &Arc<Shared>, id: u64) -> Option<&watch::Receiver<()>> {
        if self.draining.is_none() {
            let (core, task) = self.stop()?;
            let (done, wait) = watch::channel(());
            self.draining = Some(wait);
            let weak = Arc::downgrade(shared);
            shared.runtime.spawn(async move {
                let _ = task.await;
                core.pending_requests().await;
                if let Some(shared) = weak.upgrade() {
                    shared.streams.lock().unwrap().remove(&id);
                }
                drop(done);
            });
        }
        self.draining.as_ref()
    }

    /// Cancels every core request the stream waits on, ends an `open` still
    /// seeking, and drops the stream's session and window.
    fn stop(&mut self) -> Option<(Core, JoinHandle<()>)> {
        self.bag.destroy("stream aborted");
        if let Some(abort) = self.abort.take() {
            let _ = abort.send(());
        }
        if let Some((_, task)) = &self.task {
            task.abort();
        }
        self.task.take()
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.stop();
    }
}

fn unregister(shared: &Arc<Shared>, id: u64) {
    let mut streams = shared.streams.lock().unwrap();
    if let Some(a) = streams.get_mut(&id) {
        // The body is over, so this request must never close the connection
        // again: a reused HTTP/1.1 socket already carries the next request.
        // The drain fence below still tracks its worker and serving actor.
        a.close = None;
        if a.drain(shared, id).is_none() {
            streams.remove(&id);
        }
    }
}

struct Shared {
    runtime: tokio::runtime::Handle,
    token: Option<String>,
    window_bytes: u64,
    header_timeout: Duration,
    resolve: Resolve,
    next: AtomicU64,
    streams: Mutex<HashMap<u64, Active>>,
    progress: Mutex<HashMap<[u8; 32], u64>>,
    /// JS `suspended`: requests get 503, also one still resolving when the suspend began.
    suspended: AtomicBool,
    /// Bumped on every suspend. A request subscribed before the bump turns a suspend that
    /// lands mid-resolve or mid-open into a 503, and keeps it through a later resume.
    suspend_epoch: watch::Sender<u64>,
}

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
            runtime: tokio::runtime::Handle::current(),
            token: opts.token,
            window_bytes: opts.window_bytes,
            header_timeout: opts.header_timeout,
            resolve,
            next: AtomicU64::new(0),
            streams: Mutex::new(HashMap::new()),
            progress: Mutex::new(HashMap::new()),
            suspended: AtomicBool::new(false),
            suspend_epoch: watch::channel(0u64).0,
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

    /// Requests resolving, opening or streaming a body.
    pub fn active_streams(&self) -> usize {
        self.shared
            .streams
            .lock()
            .unwrap()
            .values()
            .filter(|a| a.draining.is_none())
            .count()
    }

    /// Protect the requested key and its actual source from eviction.
    pub fn streaming_keys(&self) -> HashSet<[u8; 32]> {
        let streams = self.shared.streams.lock().unwrap();
        let mut keys = HashSet::with_capacity(streams.len());
        for request in streams.values() {
            if request.draining.is_some() {
                continue;
            }
            keys.insert(request.key);
            if let Some(key) = request.serving {
                keys.insert(key);
            }
        }
        keys
    }

    /// Farthest byte served per key.
    pub fn stream_progress(&self) -> HashMap<[u8; 32], u64> {
        self.shared.progress.lock().unwrap().clone()
    }

    /// Cuts streams (of `only`, or all but `except`) off at once, e.g.
    /// before their blocks are cleared. Their requests are cancelled and their
    /// sessions and windows dropped immediately. A request already streaming a body
    /// has its connection closed, so a client that stopped reading cannot hold the
    /// socket, the body or the window behind it open; one still resolving or opening
    /// is left to answer its own status.
    pub fn abort_streams(&self, only: Option<[u8; 32]>, except: Option<[u8; 32]>) {
        let mut streams = self.shared.streams.lock().unwrap();
        streams.retain(|&id, a| {
            if except.is_some_and(|k| a.uses(k)) || only.is_some_and(|k| a.keep_after_clear(k)) {
                return true;
            }
            if a.drain(&self.shared, id).is_some() {
                a.close_connection();
                return true;
            }
            false
        });
    }

    /// Stop requests for blobs overlapping `[start, end)` on this core,
    /// including those still resolving their session or still opening. Other blobs
    /// keep streaming; a request already streaming a body has its connection closed.
    pub async fn abort_span(&self, key: [u8; 32], start: u64, end: u64) {
        if start >= end {
            return;
        }
        let mut fences = Vec::new();
        self.shared.streams.lock().unwrap().retain(|&id, request| {
            // A request whose span is empty covers no block, so no clear can
            // invalidate it: cancelling it would be a false cancel.
            if request.start_block >= request.end_block
                || request.end_block <= start
                || request.start_block >= end
                || request.keep_after_clear(key)
            {
                return true;
            }
            let fence = match request.drain(&self.shared, id) {
                Some(fence) => fence.clone(),
                None => return false,
            };
            request.close_connection();
            fences.push(fence);
            true
        });
        for mut fence in fences {
            let _ = fence.changed().await;
        }
    }

    /// JS `suspend()` / `resume()`: while suspended every request, whatever its method or
    /// query and also one whose key was still resolving when the suspend began, gets
    /// `503 Service Unavailable` instead of a stream. The epoch wakes a request that is
    /// already resolving or opening; it is not reset on resume, so that request keeps its 503.
    /// Suspension interrupts: JS `suspend()` aborts its registered streams, so a body
    /// already in flight is cut off now, not only the next request refused.
    pub fn set_suspended(&self, suspended: bool) {
        self.shared.suspended.store(suspended, Ordering::SeqCst);
        if suspended {
            self.shared.suspend_epoch.send_modify(|epoch| *epoch += 1);
            self.abort_streams(None, None);
        }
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
                    // Aborting a request closes its connection; the sender stays alive
                    // for the connection's whole lifetime, not just one request.
                    let (close, mut closed) = watch::channel(false);
                    let svc = hyper::service::service_fn(move |req| {
                        let shared = shared.clone();
                        let close = close.clone();
                        async move { Ok::<_, Infallible>(handle(shared, req, close).await) }
                    });
                    let conn = hyper::server::conn::http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(header_timeout)
                        .serve_connection(TokioIo::new(sock), svc);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => {}
                        _ = closed.changed() => {}
                    }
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

async fn handle(
    shared: Arc<Shared>,
    req: Request<Incoming>,
    close: watch::Sender<bool>,
) -> Response<Body> {
    // JS `suspend()`: while the node is suspended every request gets 503, whatever its
    // method or query, so this runs before the method and token checks.
    let suspend = shared.suspend_epoch.subscribe();
    if shared.suspended.load(Ordering::SeqCst) {
        return cors(empty(StatusCode::SERVICE_UNAVAILABLE));
    }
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
    cors(serve(shared, q, range, head, close, suspend).await)
}

async fn serve(
    shared: Arc<Shared>,
    q: Query,
    range: Option<RangeSpec>,
    head: bool,
    close: watch::Sender<bool>,
    mut suspend: watch::Receiver<u64>,
) -> Response<Body> {
    // Register before the first await. A clear while the key resolves must
    // not let this request start fetching the deleted blocks afterwards.
    let id = shared.next.fetch_add(1, Ordering::Relaxed);
    let (abort, mut aborted) = oneshot::channel();
    shared.streams.lock().unwrap().insert(
        id,
        Active {
            key: q.key,
            serving: None,
            cleared: HashSet::new(),
            start_block: q.blob.block_offset,
            end_block: q.blob.block_offset.saturating_add(q.blob.block_length),
            bag: RequestBag::new(),
            abort: Some(abort),
            task: None,
            draining: None,
            streaming: false,
            close: Some(close),
        },
    );
    let mut registered = OpeningRegistered {
        shared: shared.clone(),
        id,
        active: true,
    };
    let resolved = tokio::select! {
        biased;
        _=&mut aborted=>return empty(StatusCode::SERVICE_UNAVAILABLE),
        _=suspend.changed()=>return empty(StatusCode::SERVICE_UNAVAILABLE),
        resolved=(shared.resolve)(q.key)=>resolved,
    };
    // The node may have suspended while the key resolved: its store is closing, so no
    // stream. The flag catches a suspend already stored, the epoch one that raced it.
    if shared.suspended.load(Ordering::SeqCst) || suspend.has_changed().unwrap_or(false) {
        return empty(StatusCode::SERVICE_UNAVAILABLE);
    }
    let Some(resolved) = resolved else {
        return empty(StatusCode::NOT_FOUND);
    };
    let serving = *resolved.session.core().key();
    {
        let mut streams = shared.streams.lock().unwrap();
        let Some(request) = streams.get_mut(&id) else {
            return empty(StatusCode::SERVICE_UNAVAILABLE);
        };
        // The resolver can return a different core, but ByteStream always
        // opens q.blob. Admit its exact span under the same lock as clears.
        if request.cleared.contains(&serving) {
            return empty(StatusCode::SERVICE_UNAVAILABLE);
        }
        request.cleared = HashSet::new();
        request.serving = Some(serving);
    }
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
        let (opened_tx, opened_rx) = oneshot::channel();
        let core = resolved.session.core().clone();
        {
            let mut streams = shared.streams.lock().unwrap();
            // A suspend that completed before this point cannot be followed by a new
            // stream against the closing store.
            if shared.suspended.load(Ordering::SeqCst) {
                return empty(StatusCode::SERVICE_UNAVAILABLE);
            }
            let Some(request) = streams.get_mut(&id) else {
                return empty(StatusCode::SERVICE_UNAVAILABLE);
            };
            let bag = request.bag.clone();
            let worker = shared.clone();
            request.task = Some((
                core.clone(),
                tokio::spawn(async move {
                    let Ok(stream) = ByteStream::open_inner(&core, q.blob, opts, bag, true).await
                    else {
                        return;
                    };
                    let (tx, rx) = mpsc::channel(FRAMES);
                    if opened_tx.send(rx).is_ok() {
                        pump(worker, tx, serving, start, stream).await;
                    }
                }),
            ));
        }
        let mut suspended = false;
        let opened = tokio::select! {
            biased;
            _ = &mut aborted => None,
            _ = suspend.changed() => {
                suspended = true;
                None
            }
            opened = opened_rx => opened.ok(),
        };
        // Aborted during the open, or aborted between the open and the handoff:
        // no stream either way. The epoch covers a suspend already resumed again,
        // which the flag no longer shows and which must still answer 503, not 404.
        let aborted_answer = || {
            if suspended
                || shared.suspended.load(Ordering::SeqCst)
                || suspend.has_changed().unwrap_or(false)
            {
                empty(StatusCode::SERVICE_UNAVAILABLE)
            } else {
                empty(StatusCode::NOT_FOUND)
            }
        };
        match opened {
            Some(rx) => {
                // A suspend that raced the open, or one already stored, must still answer
                // 503 before the stream is served: the flag covers a suspend whose epoch
                // bump the wait had not seen, the epoch one that landed after the wait.
                if shared.suspended.load(Ordering::SeqCst) || suspend.has_changed().unwrap_or(false)
                {
                    return empty(StatusCode::SERVICE_UNAVAILABLE);
                }
                // The body is handed to hyper next; from here the connection may be
                // closed to cut it off if the request is aborted mid-stream. An abort
                // that landed between the open and this handoff must not serve the
                // frames already buffered, so the registry decides under this lock.
                {
                    let mut streams = shared.streams.lock().unwrap();
                    match streams.get_mut(&id) {
                        Some(request) if request.draining.is_none() => request.streaming = true,
                        _ => return aborted_answer(),
                    }
                }
                registered.active = false;
                body(shared, id, rx)
            }
            // Aborted while opening, or no such block: either way it is done.
            _ => return aborted_answer(),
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

fn body(shared: Arc<Shared>, id: u64, rx: mpsc::Receiver<Result<Frame<Bytes>, io::Error>>) -> Body {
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
}
