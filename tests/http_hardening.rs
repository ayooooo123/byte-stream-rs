//! TCP regressions for HTTP connection and request cleanup.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use byte_stream::server::{BlobServer, Resolve, Resolved, ServerOptions};
use hyperblobs::Blobs;
use hypercore::crypto::KeyPair;
use hypercore::storage::Store;
use hypercore::{Core, CoreOptions};
use hypercore_id_encoding::z32;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

const SHORT: Duration = Duration::from_millis(500);
const SOCKET: Duration = Duration::from_secs(2);

fn resolver(core: Core) -> Resolve {
    Arc::new(move |key| {
        let session = (key == *core.key()).then(|| core.session(true));
        Box::pin(async move { session.map(|session| Resolved { session }) })
    })
}

async fn server(core: Core, header_timeout: Duration) -> BlobServer {
    BlobServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            header_timeout,
            ..Default::default()
        },
        resolver(core),
    )
    .await
    .unwrap()
}

async fn blob() -> (tempfile::TempDir, Core, hyperblobs::BlobId) {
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
    let id = Blobs::new(core.clone(), 4).put(b"abcdefgh").await.unwrap();
    (dir, core, id)
}

fn path(core: &Core, id: &hyperblobs::BlobId, mime: &str) -> String {
    format!(
        "/?key={}&blob={}&type={}",
        hypercore_id_encoding::encode(core.key()),
        z32::encode(&compact_encoding::encode(id)),
        mime.replace('/', "%2F"),
    )
}

async fn until(what: &str, within: Duration, f: impl Fn() -> bool) {
    timeout(within, async {
        while !f() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

async fn read_headers(stream: TcpStream) -> io::Result<String> {
    let mut stream = BufReader::new(stream);
    let mut raw = Vec::new();
    loop {
        if stream.read_until(b'\n', &mut raw).await? == 0 {
            break;
        }
        if raw.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    Ok(String::from_utf8(raw).unwrap())
}

/// A request whose key is still resolving when the
/// server suspends gets 503, not a stream from a store that is closing.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_resolving_when_the_server_suspends_gets_503() {
    let (_dir, core, id) = blob().await;
    // This resolver reuses one core. Cancelling its last session would close
    // the core before the next request, even while a Core clone still exists.
    let _owner = core.session(false);
    let entered = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new(tokio::sync::Notify::new());
    let resolve: Resolve = {
        let (core, entered, gate) = (core.clone(), entered.clone(), gate.clone());
        Arc::new(move |key| {
            let session = (key == *core.key()).then(|| core.session(true));
            let (entered, gate) = (entered.clone(), gate.clone());
            Box::pin(async move {
                entered.notify_one();
                gate.notified().await;
                session.map(|session| Resolved { session })
            })
        })
    };
    let server = BlobServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            ..Default::default()
        },
        resolve,
    )
    .await
    .unwrap();
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        path(&core, &id, "video/mp4")
    );
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    client.write_all(request.as_bytes()).await.unwrap();
    timeout(SOCKET, entered.notified()).await.unwrap();
    server.set_suspended(true);
    // The resolver is still gated: the 503 must arrive without it finishing.
    let head = timeout(SOCKET, read_headers(client))
        .await
        .unwrap()
        .unwrap();
    assert!(head.starts_with("HTTP/1.1 503"), "{head}");
    assert_eq!(server.active_streams(), 0);

    server.set_suspended(false);
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    client.write_all(request.as_bytes()).await.unwrap();
    timeout(SOCKET, entered.notified()).await.unwrap();
    gate.notify_one();
    let mut response = String::new();
    timeout(SOCKET, client.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "resumed: {response}");
    assert!(
        response.ends_with("\r\n\r\nabcdefgh"),
        "resumed: {response}"
    );
    server.close().await;
}

/// A suspend that lands while a key resolves keeps its 503 through a later resume:
/// releasing the resolver afterwards must not turn the answer into 200.
#[tokio::test(flavor = "multi_thread")]
async fn a_resolving_request_keeps_its_503_after_the_server_resumes() {
    let (_dir, core, id) = blob().await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new(tokio::sync::Notify::new());
    let resolve: Resolve = {
        let (core, entered, gate) = (core.clone(), entered.clone(), gate.clone());
        Arc::new(move |key| {
            let session = (key == *core.key()).then(|| core.session(true));
            let (entered, gate) = (entered.clone(), gate.clone());
            Box::pin(async move {
                entered.notify_one();
                gate.notified().await;
                session.map(|session| Resolved { session })
            })
        })
    };
    let server = BlobServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            ..Default::default()
        },
        resolve,
    )
    .await
    .unwrap();
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: x\r\n\r\n",
        path(&core, &id, "video/mp4")
    );
    let mut client = TcpStream::connect(server.local_addr()).await.unwrap();
    client.write_all(request.as_bytes()).await.unwrap();
    timeout(SOCKET, entered.notified()).await.unwrap();
    server.set_suspended(true);
    server.set_suspended(false);
    gate.notify_one();
    let head = timeout(SOCKET, read_headers(client))
        .await
        .unwrap()
        .unwrap();
    assert!(head.starts_with("HTTP/1.1 503"), "resumed: {head}");
    assert_eq!(server.active_streams(), 0);
    server.close().await;
}

/// A suspend that lands while `ByteStream::open` is still waiting answers 503
/// instead of letting the open finish and serve the blob.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_opening_when_the_server_suspends_gets_503() {
    let (_dir, core, id) = blob().await;
    core.clear(id.block_offset, id.block_end().unwrap())
        .await
        .unwrap();
    let server = server(core.clone(), Duration::from_secs(5)).await;
    let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        client.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\nRange: bytes=1-\r\n\r\n",
                path(&core, &id, "video/mp4")
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    until("opening request", SHORT, || server.active_streams() == 1).await;
    server.set_suspended(true);
    let head = timeout(SOCKET, read_headers(client))
        .await
        .unwrap()
        .unwrap();
    assert!(head.starts_with("HTTP/1.1 503"), "{head}");
    assert_eq!(server.active_streams(), 0);
    server.close().await;
}

/// A suspend that is resumed again before the opening request is scheduled must
/// still answer 503: the abort it caused reaches the request after the flag is
/// clear, and the epoch, not the flag, decides the status then.
#[tokio::test(flavor = "multi_thread")]
async fn an_opening_request_keeps_its_503_after_the_server_resumes() {
    let (_dir, core, id) = blob().await;
    core.clear(id.block_offset, id.block_end().unwrap())
        .await
        .unwrap();
    let server = server(core.clone(), Duration::from_secs(5)).await;
    let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        client.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\nRange: bytes=1-\r\n\r\n",
                path(&core, &id, "video/mp4")
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    until("opening request", SHORT, || server.active_streams() == 1).await;
    server.set_suspended(true);
    server.set_suspended(false);
    let head = timeout(SOCKET, read_headers(client))
        .await
        .unwrap()
        .unwrap();
    assert!(head.starts_with("HTTP/1.1 503"), "{head}");
    assert_eq!(server.active_streams(), 0);
    server.close().await;
}

/// A suspend cuts off a body already in flight: JS `suspend()` aborts its registered
/// streams, so a request that is streaming when the suspend lands stops now.
#[tokio::test(flavor = "multi_thread")]
async fn a_suspend_cuts_off_a_body_already_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let core = Core::open(
        &store,
        CoreOptions {
            key_pair: Some(KeyPair::from_seed(&[4; 32])),
            ..Default::default()
        },
    )
    .unwrap();
    // Larger than the socket buffers, so the body cannot finish while unpolled.
    let data = vec![7u8; 16 << 20];
    let id = Blobs::new(core.clone(), 4096).put(&data).await.unwrap();
    let server = server(core.clone(), Duration::from_secs(5)).await;
    let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        client.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\n\r\n",
                path(&core, &id, "video/mp4")
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    // Read the headers only; the rest of the body backpressures the server.
    let mut seen = Vec::new();
    let mut buf = [0u8; 4096];
    timeout(SOCKET, async {
        while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = client.read(&mut buf).await.unwrap();
            assert!(n > 0, "socket closed before the headers");
            seen.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .unwrap();
    assert!(
        String::from_utf8_lossy(&seen).starts_with("HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&seen)
    );
    until("the body in flight", SOCKET, || {
        server.active_streams() == 1
    })
    .await;
    server.set_suspended(true);
    until("the in-flight body cut off", SOCKET, || {
        server.active_streams() == 0
    })
    .await;
    server.close().await;
}

/// While suspended every request gets 503, including OPTIONS, an unsupported
/// method, and a request the server would otherwise reject.
#[tokio::test(flavor = "multi_thread")]
async fn a_suspended_server_answers_every_request_with_503() {
    let (_dir, core, _) = blob().await;
    let server = server(core, Duration::from_secs(5)).await;
    server.set_suspended(true);
    for request in [
        "OPTIONS / HTTP/1.1\r\nHost: x\r\n\r\n",
        "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n",
        "GET /?key=nope HTTP/1.1\r\nHost: x\r\n\r\n",
    ] {
        let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
            .await
            .unwrap()
            .unwrap();
        timeout(SOCKET, client.write_all(request.as_bytes()))
            .await
            .unwrap()
            .unwrap();
        let head = timeout(SOCKET, read_headers(client))
            .await
            .unwrap()
            .unwrap();
        assert!(head.starts_with("HTTP/1.1 503"), "{request:?}: {head}");
    }
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn abort_span_cancels_resolution_without_interrupting_a_sibling_or_reopen() {
    let (_dir, core, id) = blob().await;
    let keep = core.session(true);
    let other = Blobs::new(core.clone(), 4).put(b"ijklmnop").await.unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    let resolve: Resolve = {
        let gate = gate.clone();
        let core = core.clone();
        Arc::new(move |_| {
            let session = core.session(true);
            let gate = gate.clone();
            Box::pin(async move {
                gate.notified().await;
                Some(Resolved { session })
            })
        })
    };
    let server = BlobServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            ..Default::default()
        },
        resolve,
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    let request = |path: String| async move {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        sock.write_all(
            format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
        sock
    };
    let film = path(&core, &id, "video/mp4");
    let mut a = request(film.clone()).await;
    let mut b = request(path(&core, &other, "video/mp4")).await;
    until("both requests resolving", SOCKET, || {
        server.active_streams() == 2
    })
    .await;
    server.abort_span(*core.key(), 1, 2).await;
    let mut response = Vec::new();
    timeout(SOCKET, a.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with(b"HTTP/1.1 503"));
    assert_eq!(server.active_streams(), 1);
    gate.notify_one();
    response.clear();
    timeout(SOCKET, b.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.ends_with(b"ijklmnop"));
    let mut next = request(film).await;
    gate.notify_one();
    response.clear();
    timeout(SOCKET, next.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.ends_with(b"abcdefgh"));
    until("all readers released", SOCKET, || {
        server.active_streams() == 0
    })
    .await;
    server.close().await;
    drop(keep);
}

#[tokio::test(flavor = "multi_thread")]
async fn abort_span_tracks_an_alternate_before_and_after_resolution() {
    use protomux::{Mux, StreamInfo, memory};
    let (_dir, core, film) = blob().await;
    let sibling = Blobs::new(core.clone(), 4).put(b"ijklmnop").await.unwrap();
    let (_peer_dir, peer, _) = blob().await;
    Blobs::new(peer.clone(), 4).put(b"ijklmnop").await.unwrap();
    let _hold = core.session(true);
    let _source = peer.session(true);
    let requested = [42; 32];
    let actual = *core.key();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let resolve: Resolve = {
        let gate = gate.clone();
        let core = core.clone();
        Arc::new(move |key| {
            assert_eq!(key, requested);
            let session = core.session(true);
            let gate = gate.clone();
            Box::pin(async move {
                gate.acquire().await.unwrap().forget();
                Some(Resolved { session })
            })
        })
    };
    let server = BlobServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            ..Default::default()
        },
        resolve,
    )
    .await
    .unwrap();
    let get = async |id| {
        let mut sock = TcpStream::connect(server.local_addr()).await.unwrap();
        let url = server.link(&requested, &id, "video/mp4");
        sock.write_all(
            format!("GET {url} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
        sock
    };
    let mut pending = get(film).await;
    let mut other = get(sibling).await;
    until("two alternate lookups", SOCKET, || {
        server.active_streams() == 2
    })
    .await;
    server.abort_span(actual, 1, 2).await;
    gate.add_permits(2);
    let mut response = Vec::new();
    timeout(SOCKET, pending.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(
        response.starts_with(b"HTTP/1.1 503"),
        "a late alternate ignored the clear"
    );
    response.clear();
    timeout(SOCKET, other.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.ends_with(b"ijklmnop"));

    core.clear(1, 2).await.unwrap();
    core.clear(3, 4).await.unwrap();
    gate.add_permits(4);
    let prefix = async |id| {
        let mut sock = BufReader::new(get(id).await);
        let mut first = [0; 4];
        timeout(SOCKET, async {
            let mut line = String::new();
            while sock.read_line(&mut line).await.unwrap() > 0 && line != "\r\n" {
                line.clear()
            }
            sock.read_exact(&mut first).await.unwrap();
        })
        .await
        .unwrap();
        (first, sock)
    };
    let (a, mut by_request) = prefix(film).await;
    assert_eq!(&a, b"abcd");
    assert_eq!(
        server.streaming_keys(),
        [requested, actual].into_iter().collect()
    );
    assert!(!server.stream_progress().contains_key(&requested));
    assert!(server.stream_progress().contains_key(&actual));
    server.abort_span(requested, 0, 1).await;
    assert_eq!(
        timeout(SOCKET, by_request.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let (_, mut by_source) = prefix(film).await;
    let (b, mut kept) = prefix(sibling).await;
    assert_eq!(&b, b"ijkl");
    server.abort_span(actual, 0, 2).await;
    core.clear(0, 2).await.unwrap();
    assert_eq!(
        timeout(SOCKET, by_source.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );

    let ((ar, aw), (br, bw)) = memory::duplex(64);
    let info = |is_initiator| StreamInfo {
        is_initiator,
        handshake_hash: Some([7u8; 64]),
        remote_public_key: None,
    };
    let ma = Mux::new(ar, aw, info(true));
    let mb = Mux::new(br, bw, info(false));
    peer.replicate(&ma);
    core.replicate(&mb);
    response.clear();
    timeout(SOCKET, kept.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response, b"mnop");
    assert_eq!(
        core.count_local(0, 2),
        0,
        "the discarded film was fetched again"
    );
    response.clear();
    timeout(SOCKET, get(film).await.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.ends_with(b"abcdefgh"));
    server.close().await;
}

/// A blob with no blocks occupies an empty span, so an overlapping clear must not
/// cancel its request: it is still waiting to be served.
#[tokio::test(flavor = "multi_thread")]
async fn abort_span_keeps_a_request_whose_blob_has_no_blocks() {
    let (_dir, core, _) = blob().await;
    let empty = Blobs::new(core.clone(), 4).put(b"").await.unwrap();
    assert_eq!(empty.block_length, 0);
    let gate = Arc::new(tokio::sync::Notify::new());
    let resolve: Resolve = {
        let gate = gate.clone();
        let core = core.clone();
        Arc::new(move |_| {
            let session = core.session(true);
            let gate = gate.clone();
            Box::pin(async move {
                gate.notified().await;
                Some(Resolved { session })
            })
        })
    };
    let server = BlobServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            ..Default::default()
        },
        resolve,
    )
    .await
    .unwrap();
    let mut sock = TcpStream::connect(server.local_addr()).await.unwrap();
    sock.write_all(
        format!(
            "GET {} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
            path(&core, &empty, "video/mp4")
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    until("the empty request resolving", SOCKET, || {
        server.active_streams() == 1
    })
    .await;
    // The clear's span covers the empty blob's block offset.
    server.abort_span(*core.key(), 1, 3).await;
    gate.notify_one();
    let mut response = Vec::new();
    timeout(SOCKET, sock.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    until("the empty request released", SOCKET, || {
        server.active_streams() == 0
    })
    .await;
    server.close().await;
}

/// A client that stops reading backpressures its connection. Aborting the request
/// must close that connection: hyper cannot write a body to a client that never
/// reads, so a paused client would otherwise hold the socket, the body and the
/// prefetch buffer behind it open for as long as it likes.
#[tokio::test(flavor = "multi_thread")]
async fn abort_streams_closes_a_backpressured_connection() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let core = Core::open(
        &store,
        CoreOptions {
            key_pair: Some(KeyPair::from_seed(&[3; 32])),
            ..Default::default()
        },
    )
    .unwrap();
    // Blocks bigger than any socket buffer, so a paused client cannot drain the body.
    let data = vec![3u8; 8 << 22];
    let id = Blobs::new(core.clone(), 4 << 20).put(&data).await.unwrap();
    let server = server(core.clone(), Duration::from_secs(5)).await;
    let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        client.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\n\r\n",
                path(&core, &id, "video/mp4")
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    // Read the headers only; the rest of the body backpressures the server.
    let mut seen = Vec::new();
    let mut buf = [0u8; 4096];
    timeout(SOCKET, async {
        while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = client.read(&mut buf).await.unwrap();
            assert!(n > 0, "socket closed before the headers");
            seen.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .unwrap();
    assert!(
        String::from_utf8_lossy(&seen).starts_with("HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&seen)
    );
    until("the body in flight", SOCKET, || {
        server.active_streams() == 1
    })
    .await;
    sleep(SHORT).await;
    server.abort_streams(None, None);
    until("the request released", SOCKET, || {
        server.active_streams() == 0
    })
    .await;
    // Draining to the end must not deliver the frames the server had buffered:
    // the aborted connection is closed, not kept for a client that never reads.
    let mut rest = Vec::new();
    let _ = timeout(SOCKET, client.read_to_end(&mut rest))
        .await
        .expect("the aborted connection stayed open");
    assert!(
        rest.len() < 12 << 20,
        "the aborted connection kept writing {} bytes",
        rest.len()
    );
    server.close().await;
}

#[test]
fn abort_span_fences_an_already_connected_peer_reply() {
    check_queued_reply(Stop::Active)
}

#[test]
fn abort_span_fences_a_disconnected_peer_reply() {
    check_queued_reply(Stop::Disconnect)
}

#[test]
fn abort_span_fences_a_previous_cancellation() {
    check_queued_reply(Stop::Abort)
}

enum Stop {
    Active,
    Disconnect,
    Abort,
}

// Each source controls when its proof can be built. The reader's storage
// worker holds the first commit so a second reply queues ahead of cancellation.
fn check_queued_reply(stop: Stop) {
    use protomux::{FrameRead, Mux, StreamInfo, memory};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::runtime::Builder;

    struct Observe(memory::MemoryReader, Arc<AtomicBool>, [u8; 4]);
    impl FrameRead for Observe {
        async fn read(&mut self) -> io::Result<Option<bytes::Bytes>> {
            let frame = self.0.read().await?;
            if frame
                .as_ref()
                .is_some_and(|f| f.windows(4).any(|w| w == self.2))
            {
                self.1.store(true, Ordering::Release);
            }
            Ok(frame)
        }
    }

    fn pause_worker() -> std::sync::mpsc::Sender<()> {
        let (release, gate) = std::sync::mpsc::channel();
        tokio::task::spawn_blocking(move || {
            let _ = gate.recv();
        });
        release
    }
    let runtime = || {
        Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap()
    };
    let a = runtime();
    let b = runtime();
    let source = async |missing| {
        let (dir, core, _) = blob().await;
        Blobs::new(core.clone(), 4).put(b"ijklmnop").await.unwrap();
        core.clear(missing, missing + 1).await.unwrap();
        let held = core.session(true);
        core.set_active(true);
        (dir, core, held, pause_worker())
    };
    let (_da, pa, _ha, release_a) = a.block_on(source(3));
    let (_db, pb, _hb, release_b) = b.block_on(source(1));
    let observed = Arc::new(AtomicBool::new(false));
    let queued = Arc::new(tokio::sync::Notify::new());
    let receiver = Builder::new_current_thread()
        // Only acknowledge the actual data frame after this single-thread
        // executor has run the mux and forwarder to quiescence. The actor is
        // then waiting on the first storage commit, with A in its mailbox.
        .on_thread_park({
            let observed = observed.clone();
            let queued = queued.clone();
            move || {
                if observed.swap(false, Ordering::AcqRel) {
                    queued.notify_one()
                }
            }
        })
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    receiver.block_on(async {
        let (_dir, core, film) = blob().await;
        let sibling = Blobs::new(core.clone(), 4).put(b"ijklmnop").await.unwrap();
        core.clear(1, 2).await.unwrap();
        core.clear(3, 4).await.unwrap();
        let _hold = core.session(true);
        let server = server(core.clone(), SOCKET).await;
        let prefix = async |id| {
            let mut socket = TcpStream::connect(server.local_addr()).await.unwrap();
            let url = path(&core, &id, "video/mp4");
            socket
                .write_all(
                    format!("GET {url} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            let mut sock = BufReader::new(socket);
            let mut first = [0; 4];
            timeout(SOCKET, async {
                let mut line = String::new();
                while sock.read_line(&mut line).await.unwrap() > 0 && line != "\r\n" {
                    line.clear()
                }
                sock.read_exact(&mut first).await.unwrap();
            })
            .await
            .unwrap();
            (first, sock)
        };
        let (first, selected) = prefix(film).await;
        let mut selected = Some(selected);
        let (other, mut retained) = prefix(sibling).await;
        assert_eq!(&first, b"abcd");
        assert_eq!(&other, b"ijkl");

        let connect = |peer: &Core, payload| {
            let ((ar, aw), (br, bw)) = memory::duplex(64);
            let info = |is_initiator| StreamInfo {
                is_initiator,
                handshake_hash: Some([7u8; 64]),
                remote_public_key: None,
            };
            let ma = Mux::new(ar, aw, info(true));
            let mb = Mux::new(Observe(br, observed.clone(), payload), bw, info(false));
            peer.replicate(&ma);
            core.replicate(&mb);
            (ma, mb)
        };
        let _a = connect(&pa, *b"efgh");
        let _b = connect(&pb, *b"mnop");
        timeout(SOCKET, async {
            while core.inflight_requests().await != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both blocks requested");
        let release_commit = pause_worker();
        release_b.send(()).unwrap();
        timeout(SOCKET, queued.notified())
            .await
            .expect("sibling commit entered");
        release_a.send(()).unwrap();
        timeout(SOCKET, queued.notified())
            .await
            .expect("selected reply queued");
        match stop {
            Stop::Active => (),
            Stop::Disconnect => {
                drop(selected.take());
                timeout(SOCKET, async {
                    while server.active_streams() != 1 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("selected HTTP client disconnected");
            }
            Stop::Abort => {
                let mut earlier = Box::pin(server.abort_span(*core.key(), 1, 2));
                std::future::poll_fn(|cx| {
                    assert!(earlier.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
            }
        }
        // Block zero is also retained by a separate excerpt. Clear only the
        // unprotected suffix; its proof remains valid against the shared tree.
        let mut clear = Box::pin(async {
            server.abort_span(*core.key(), 1, 2).await;
            core.clear(1, 2).await
        });
        std::future::poll_fn(|cx| {
            assert!(clear.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        release_commit.send(()).unwrap();
        timeout(SOCKET, clear).await.unwrap().unwrap();
        timeout(SOCKET, core.pending_requests()).await.unwrap();
        let mut rest = Vec::new();
        timeout(SOCKET, retained.read_to_end(&mut rest))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&rest, b"mnop");
        if let Some(mut selected) = selected {
            assert_eq!(
                timeout(SOCKET, selected.read(&mut [0]))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        }
        assert!(core.has(0));
        let restored = core.count_local(1, 2);
        let (fresh, mut response) = prefix(film).await;
        rest.clear();
        timeout(SOCKET, response.read_to_end(&mut rest))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&fresh, b"abcd");
        assert_eq!(&rest, b"efgh");
        server.close().await;
        assert_eq!(restored, 0, "a queued peer reply restored a cleared block");
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnect_during_open_frees_the_request() {
    let (_dir, core, id) = blob().await;
    core.clear(id.block_offset, id.block_end().unwrap())
        .await
        .unwrap();
    let baseline = core.session_count();
    let server = server(core.clone(), Duration::from_secs(5)).await;
    let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        client.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\nRange: bytes=1-\r\n\r\n",
                path(&core, &id, "video/mp4")
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    until("opening request", SHORT, || server.active_streams() == 1).await;
    drop(client);
    until("request cleanup", SHORT, || {
        server.active_streams() == 0 && core.session_count() == baseline
    })
    .await;
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_client_is_dropped_by_the_header_timeout() {
    let (_dir, core, _) = blob().await;
    let server = server(core, Duration::from_millis(200)).await;
    for partial in [b"".as_slice(), b"GET / HTTP/1.1\r\nHo".as_slice()] {
        let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
            .await
            .unwrap()
            .unwrap();
        if !partial.is_empty() {
            timeout(SOCKET, client.write_all(partial))
                .await
                .unwrap()
                .unwrap();
        }
        // The server must close the connection within SOCKET. It may send a timeout response
        // first (the HTTP library's choice), so read through it to the end of the stream.
        let mut sink = [0; 256];
        timeout(SOCKET, async {
            while !matches!(client.read(&mut sink).await, Ok(0) | Err(_)) {}
        })
        .await
        .expect("the server keeps a silent client open");
    }
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_keep_alive_connection_is_closed() {
    let (_dir, core, _) = blob().await;
    let server = server(core, Duration::from_millis(200)).await;
    let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        client.write_all(b"OPTIONS / HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n"),
    )
    .await
    .unwrap()
    .unwrap();
    // Keep the socket: the response must arrive, then the server must close the idle connection.
    let mut client = BufReader::new(client);
    let mut raw = Vec::new();
    timeout(SOCKET, async {
        while !raw.ends_with(b"\r\n\r\n") {
            assert_ne!(client.read_until(b'\n', &mut raw).await.unwrap(), 0);
        }
    })
    .await
    .unwrap();
    let headers = String::from_utf8(raw).unwrap();
    assert!(headers.starts_with("HTTP/1.1 204"), "{headers}");
    let mut rest = Vec::new();
    let closed = timeout(Duration::from_secs(2), client.read_until(b'\n', &mut rest))
        .await
        .expect("the server keeps an idle kept-alive connection open");
    assert!(matches!(closed, Ok(0) | Err(_)), "{closed:?}");
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_are_capped() {
    let (_dir, core, _) = blob().await;
    let server = server(core, Duration::from_secs(5)).await;
    let mut clients = Vec::with_capacity(256);
    for _ in 0..256 {
        clients.push(
            timeout(SOCKET, TcpStream::connect(server.local_addr()))
                .await
                .unwrap()
                .unwrap(),
        );
    }
    let mut extra = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        extra.write_all(b"OPTIONS / HTTP/1.1\r\nHost: x\r\n\r\n"),
    )
    .await
    .unwrap()
    .unwrap();
    let mut one = [0; 1];
    assert!(
        timeout(Duration::from_millis(200), extra.read(&mut one))
            .await
            .is_err()
    );
    clients.remove(0);
    let headers = timeout(SOCKET, read_headers(extra)).await.unwrap().unwrap();
    assert!(headers.starts_with("HTTP/1.1 204"), "{headers}");
    drop(clients);
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn type_query_is_restricted_and_nosniff_is_sent() {
    let (_dir, core, id) = blob().await;
    let server = server(core.clone(), Duration::from_secs(5)).await;
    for (mime, expected) in [
        ("text/html", "application/octet-stream"),
        ("video/mp4", "video/mp4"),
    ] {
        let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
            .await
            .unwrap()
            .unwrap();
        timeout(
            SOCKET,
            client.write_all(
                format!(
                    "HEAD {} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
                    path(&core, &id, mime)
                )
                .as_bytes(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let headers = timeout(SOCKET, read_headers(client))
            .await
            .unwrap()
            .unwrap();
        assert!(
            headers.contains(&format!("content-type: {expected}\r\n")),
            "{headers}"
        );
        assert!(
            headers.contains("x-content-type-options: nosniff\r\n"),
            "{headers}"
        );
    }
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn close_stops_a_request_that_is_still_opening() {
    let (_dir, core, id) = blob().await;
    core.clear(id.block_offset, id.block_end().unwrap())
        .await
        .unwrap();
    let baseline = core.session_count();
    let server = server(core.clone(), Duration::from_secs(5)).await;
    let mut client = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        client.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\nRange: bytes=1-\r\n\r\n",
                path(&core, &id, "video/mp4")
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    until("opening request", SHORT, || server.active_streams() == 1).await;
    server.close().await;
    until("session cleanup", SHORT, || {
        core.session_count() == baseline
    })
    .await;
    drop(client);
}

/// A completed request must not close its connection when its span is aborted
/// later: on a reused HTTP/1.1 socket the abort would cut off the next request.
/// The actor runtime is driven separately and stays idle here, so the finished
/// request's drain cannot complete while the reuse happens.
#[test]
fn aborting_a_finished_span_keeps_a_reused_connection() {
    let actor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let http = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let (core, _owner, film, other) = actor.block_on(async {
        let core = Core::open(
            &store,
            CoreOptions {
                key_pair: Some(KeyPair::from_seed(&[9; 32])),
                ..Default::default()
            },
        )
        .unwrap();
        let owner = core.session(true);
        let blobs = Blobs::new(core.clone(), 4);
        let film = blobs.put(b"abcdefgh").await.unwrap();
        let other = blobs.put(b"ijklmnop").await.unwrap();
        (core, owner, film, other)
    });
    http.block_on(async {
        // One permit for the first request; the second waits for it, so the
        // reuse happens while the second request is still resolving.
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let resolve: Resolve = {
            let core = core.clone();
            let permits = permits.clone();
            Arc::new(move |_| {
                let session = core.session(true);
                let permits = permits.clone();
                Box::pin(async move {
                    permits.acquire().await.unwrap().forget();
                    Some(Resolved { session })
                })
            })
        };
        let server = BlobServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            ServerOptions::default(),
            resolve,
        )
        .await
        .unwrap();
        let mut sock = BufReader::new(TcpStream::connect(server.local_addr()).await.unwrap());
        sock.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\n\r\n",
                server.link(core.key(), &film, "video/mp4")
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        timeout(SOCKET, async {
            loop {
                let mut line = String::new();
                assert_ne!(sock.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
        })
        .await
        .unwrap();
        let mut bytes = [0u8; 8];
        sock.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"abcdefgh");
        // The body is over: the request is draining, not streaming.
        assert_eq!(server.active_streams(), 0);
        sock.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
                server.link(core.key(), &other, "video/mp4")
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        until("the reused request resolving", SOCKET, || {
            server.active_streams() == 1
        })
        .await;
        // Aborting the finished request must find its drain fence and must not
        // close the connection the second request now owns.
        let mut cancel = Box::pin(server.abort_span(*core.key(), 0, 2));
        std::future::poll_fn(|cx| {
            assert!(
                cancel.as_mut().poll(cx).is_pending(),
                "the finished request left no fence to abort"
            );
            std::task::Poll::Ready(())
        })
        .await;
        sleep(Duration::from_millis(30)).await;
        permits.add_permits(1);
        let mut seen = Vec::new();
        timeout(SOCKET, sock.read_to_end(&mut seen))
            .await
            .unwrap()
            .unwrap();
        assert!(
            seen.ends_with(b"ijklmnop"),
            "the reused request lost its body: {:?}",
            String::from_utf8_lossy(&seen)
        );
    });
}

/// A request cancelled while its worker is still opening must not stream:
/// the clear took its blocks, and the seek behind them is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn abort_span_cancels_a_pending_worker_open() {
    let (_dir, core, id) = blob().await;
    core.clear(id.block_offset, id.block_end().unwrap())
        .await
        .unwrap();
    let _owner = core.session(true);
    let baseline = core.session_count();
    let server = server(core.clone(), Duration::from_secs(5)).await;
    let mut sock = timeout(SOCKET, TcpStream::connect(server.local_addr()))
        .await
        .unwrap()
        .unwrap();
    timeout(
        SOCKET,
        sock.write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: x\r\nRange: bytes=1-\r\nConnection: close\r\n\r\n",
                path(&core, &id, "video/mp4")
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(SOCKET, async {
        while core.pending_requests().await == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(core.session_count(), baseline + 2);
    timeout(SOCKET, server.abort_span(*core.key(), 1, 2))
        .await
        .unwrap();
    assert_eq!(core.pending_requests().await, 0);
    let mut res = Vec::new();
    timeout(SOCKET, sock.read_to_end(&mut res))
        .await
        .unwrap()
        .unwrap();
    assert!(
        !res.starts_with(b"HTTP/1.1 206"),
        "the cancelled seek still streamed: {:?}",
        String::from_utf8_lossy(&res)
    );
    assert_eq!(core.session_count(), baseline);
    assert!(!core.is_closed());
    server.close().await;
}
