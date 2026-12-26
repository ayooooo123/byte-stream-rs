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
