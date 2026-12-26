//! Guarded mode: an admission policy gates every uncached demand read, so a
//! refused download fails closed for that download only and the peer is never
//! asked for the block. Cached reads and local seeks never consult the policy.
//!
//! The proof is measured on the same code path the server uses: the writer core
//! logs the block requests it receives at the transport, so "no network download"
//! is a peer-side fact, not "the block did not arrive".

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use byte_stream::server::{
    Admission, BlobServer, ReservedAdmission, Resolve, Resolved, ServerOptions,
};
use byte_stream::{ByteStream, InFlight, StreamOptions};
use hyperblobs::{BlobId, Blobs};
use hypercore::crypto::KeyPair;
use hypercore::storage::Store;
use hypercore::{Core, CoreOptions, GetOptions, RequestBag};
use hypercore_id_encoding::z32;
use protomux::{FrameRead, Mux, StreamInfo, memory};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;

const BLOCK: usize = 4096;

/// A transport that records every hypercore block request the writer receives,
/// so a refused download is proven to reach the peer zero times.
struct RequestLog {
    inner: memory::MemoryReader,
    log: Arc<Mutex<Vec<u64>>>,
}

impl FrameRead for RequestLog {
    async fn read(&mut self) -> io::Result<Option<compact_encoding::Bytes>> {
        let frame = self.inner.read().await?;
        if let Some(buf) = &frame
            && let Ok(protomux::frame::Frame::Single(protomux::frame::Item::Message {
                kind: 1,
                payload,
                ..
            })) = protomux::frame::decode(buf.clone())
            && let Ok(request) = compact_encoding::decode::<hypercore::messages::Request>(payload)
            && let Some(block) = request.block
        {
            self.log.lock().unwrap().push(block.index);
        }
        Ok(frame)
    }
}

struct Harness {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    writer: Core,
    reader: Core,
    id: BlobId,
    requests: Arc<Mutex<Vec<u64>>>,
    _muxes: (Mux, Mux),
    _session: hypercore::Session,
}

async fn setup(blocks: usize) -> Harness {
    let (wdir, rdir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let wstore = Store::open(wdir.path()).unwrap();
    let rstore = Store::open(rdir.path()).unwrap();
    let writer = Core::open(
        &wstore,
        CoreOptions {
            key_pair: Some(KeyPair::from_seed(&[5; 32])),
            ..Default::default()
        },
    )
    .unwrap();
    let data: Vec<u8> = (0..blocks * BLOCK).map(|i| (i * 7 % 251) as u8).collect();
    let id = Blobs::new(writer.clone(), BLOCK).put(&data).await.unwrap();
    assert_eq!(
        (id.block_offset, id.byte_offset),
        (0, 0),
        "blob is not core-aligned"
    );
    let reader = Core::open(
        &rstore,
        CoreOptions {
            key: Some(*writer.key()),
            ..Default::default()
        },
    )
    .unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let ((ar, aw), (br, bw)) = memory::duplex(64);
    let info = |is_initiator| StreamInfo {
        is_initiator,
        handshake_hash: Some([7u8; 64]),
        remote_public_key: None,
    };
    // End A is the writer: it reads what the reader sends, so the log sees requests.
    let ma = Mux::new(
        RequestLog {
            inner: ar,
            log: requests.clone(),
        },
        aw,
        info(true),
    );
    let mb = Mux::new(br, bw, info(false));
    writer.replicate(&ma);
    reader.replicate(&mb);
    let session = reader.session(true);
    assert!(
        timeout(Duration::from_secs(10), session.update(None))
            .await
            .unwrap()
            .unwrap(),
        "reader never learned the writer's length"
    );
    assert!(!reader.has(0), "setup downloaded block data");
    Harness {
        _dirs: (wdir, rdir),
        writer,
        reader,
        id,
        requests,
        _muxes: (ma, mb),
        _session: session,
    }
}

fn policy<F: Fn(u64, Option<u64>) -> bool + Send + Sync + 'static>(f: F) -> Admission {
    Arc::new(f)
}

/// Teaches the reader the blob's tree (sizes and hashes) from a peer seek while
/// the block data stays uncached: then the core can report a block's own size.
async fn warm_tree(h: &Harness) {
    // Byte 1 cannot be located from the length proof alone, so the peer must
    // send the tree.
    assert!(
        timeout(Duration::from_secs(10), h.reader.seek(1, true))
            .await
            .unwrap()
            .unwrap()
            .is_some(),
        "reader never learned the blob's tree"
    );
    assert!(h.reader.byte_range(0).is_ok(), "tree still unknown");
    assert!(!h.reader.has(0), "warm-up downloaded block data");
}

fn block_bytes(h: &Harness, index: u64) -> Vec<u8> {
    h.writer
        .get_local(index)
        .unwrap()
        .expect("writer block")
        .to_vec()
}

fn path(core: &Core, blob: &BlobId, mime: &str) -> String {
    format!(
        "/?key={}&blob={}&type={}",
        hypercore_id_encoding::encode(core.key()),
        z32::encode(&compact_encoding::encode(blob)),
        mime.replace('/', "%2F"),
    )
}

async fn guarded_server(core: Core, admission: Admission) -> BlobServer {
    let resolve: Resolve = Arc::new(move |key| {
        let session = (key == *core.key()).then(|| core.session(true));
        Box::pin(async move { session.map(|session| Resolved { session }) })
    });
    BlobServer::bind_guarded(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            ..Default::default()
        },
        resolve,
        admission,
    )
    .await
    .unwrap()
}

/// A server whose policy also reserves each admitted block's cost in `in_flight`.
async fn reserved_server(
    core: Core,
    admission: ReservedAdmission,
    in_flight: InFlight,
) -> BlobServer {
    let resolve: Resolve = Arc::new(move |key| {
        let session = (key == *core.key()).then(|| core.session(true));
        Box::pin(async move { session.map(|session| Resolved { session }) })
    });
    BlobServer::bind_reserved(
        "127.0.0.1:0".parse().unwrap(),
        ServerOptions {
            token: None,
            ..Default::default()
        },
        resolve,
        admission,
        in_flight,
    )
    .await
    .unwrap()
}

struct Reply {
    status: u16,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Reply {
    fn content_length(&self) -> usize {
        self.headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }
}

async fn get(addr: SocketAddr, target: &str, range: Option<&str>) -> Reply {
    let range = range.map(|r| format!("Range: {r}\r\n")).unwrap_or_default();
    let request = format!("GET {target} HTTP/1.1\r\nHost: x\r\n{range}\r\n");
    let mut sock = TcpStream::connect(addr).await.unwrap();
    sock.write_all(request.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(sock);
    let mut head = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await.unwrap() == 0 {
            break;
        }
        if line == "\r\n" {
            break;
        }
        head.push_str(&line);
    }
    let mut lines = head.lines();
    let status = lines
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let headers: HashMap<String, String> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    let mut filled = 0;
    while filled < len {
        match reader.read(&mut body[filled..]).await {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(_) => break,
        }
    }
    body.truncate(filled);
    Reply {
        status,
        headers,
        body,
    }
}

/// ALLOWED FIRST FETCH: the policy admits the first uncached block and the HTTP
/// body delivers it.
#[tokio::test(flavor = "multi_thread")]
async fn an_admitted_first_block_is_delivered() {
    let h = setup(4).await;
    // A fresh core: its tree cannot report block 0's own size yet, so the policy
    // is handed the conservative allowance, the core's total stored bytes.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();
    let server = guarded_server(
        h.reader.clone(),
        policy(move |index, cost| {
            sink.lock().unwrap().push((index, cost));
            index == 0
        }),
    )
    .await;
    let target = path(&h.reader, &h.id, "video/mp4");
    let reply = timeout(
        Duration::from_secs(10),
        get(server.local_addr(), &target, Some("bytes=0-4095")),
    )
    .await
    .unwrap();
    assert_eq!(reply.status, 206, "{:?}", reply.headers);
    assert_eq!(reply.content_length(), BLOCK);
    assert_eq!(
        reply.body,
        block_bytes(&h, 0),
        "body is not the first block"
    );
    let costs = seen.lock().unwrap().clone();
    assert_eq!(costs.len(), 1, "policy consulted more than once: {costs:?}");
    assert_eq!(costs[0].0, 0);
    let cost = costs[0].1.expect("no bound for block 0");
    assert!(
        cost >= h.reader.byte_length(),
        "cost {cost} did not cover the core's conservative allowance {}",
        h.reader.byte_length()
    );
    // The block really came off the wire: the writer was asked for it.
    let requests = h.requests.lock().unwrap().clone();
    assert!(
        requests.contains(&0),
        "writer was never asked for block 0: {requests:?}"
    );
    eprintln!(
        "ALLOWED FIRST FETCH: status={} body={} bytes, policy={:?}, peer block requests={:?}",
        reply.status,
        reply.body.len(),
        seen.lock().unwrap(),
        requests
    );
    server.close().await;
}

/// DENIED LATER MISS: the policy holds block 1 until the client has read block 0
/// off the wire, then refuses it. So the first block really was served, the
/// response fails closed after it, and the peer is never asked for block 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_denied_miss_fails_closed_and_is_never_requested() {
    let h = setup(4).await;
    let read = Arc::new((Mutex::new(false), Condvar::new()));
    let gate = read.clone();
    let server = guarded_server(
        h.reader.clone(),
        policy(move |index, _cost| {
            if index == 0 {
                return true;
            }
            // Block 1 waits for the client to read block 0, then is refused.
            // The wait is a blocking one on a worker thread, so tell the
            // runtime to keep the connection task going beside it.
            let (lock, cond) = &*gate;
            tokio::task::block_in_place(|| {
                let waiting = lock.lock().unwrap();
                let _ = cond.wait_timeout_while(waiting, Duration::from_secs(10), |done| !*done);
            });
            false
        }),
    )
    .await;
    let target = path(&h.reader, &h.id, "video/mp4");
    let mut client = BufReader::new(TcpStream::connect(server.local_addr()).await.unwrap());
    let request = format!("GET {target} HTTP/1.1\r\nHost: x\r\n\r\n");
    client
        .get_mut()
        .write_all(request.as_bytes())
        .await
        .unwrap();
    let mut status = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = timeout(Duration::from_secs(10), client.read_until(b'\n', &mut line))
            .await
            .expect("no response headers")
            .unwrap();
        assert!(n > 0, "connection closed during the headers");
        if status.is_empty() {
            status.extend_from_slice(&line);
        }
        if line == b"\r\n" {
            break;
        }
    }
    let mut first = vec![0u8; BLOCK];
    timeout(Duration::from_secs(10), client.read_exact(&mut first))
        .await
        .expect("the first block never arrived")
        .unwrap();
    assert!(
        status.starts_with(b"HTTP/1.1 200"),
        "status: {:?}",
        String::from_utf8_lossy(&status)
    );
    assert_eq!(
        first,
        block_bytes(&h, 0),
        "the first block was not delivered"
    );
    // Only now may the policy refuse block 1.
    {
        let (lock, cond) = &*read;
        *lock.lock().unwrap() = true;
        cond.notify_all();
    }
    let mut rest = Vec::new();
    timeout(Duration::from_secs(10), client.read_to_end(&mut rest))
        .await
        .expect("the response never ended")
        .unwrap();
    let delivered = BLOCK + rest.len();
    assert!(
        delivered < BLOCK * 4,
        "the response looked complete: {delivered} bytes"
    );
    // NO NETWORK DOWNLOAD: block 0 was asked for, block 1 never was.
    let requests = h.requests.lock().unwrap().clone();
    assert!(
        requests.contains(&0),
        "writer was never asked for block 0: {requests:?}"
    );
    assert!(
        !requests.contains(&1),
        "writer was asked for the denied block 1: {requests:?}"
    );
    assert!(!h.reader.has(1), "the denied block arrived locally");
    eprintln!(
        "DENIED LATER MISS: delivered {} of {} declared bytes (block 0 whole), peer block requests={:?}, has(1)={}",
        delivered,
        BLOCK * 4,
        requests,
        h.reader.has(1)
    );
    server.close().await;
}

/// CACHED PLAYBACK: with the policy refusing everything, a block already present
/// locally is still served in full, and neither the policy nor the peer is touched.
#[tokio::test(flavor = "multi_thread")]
async fn a_cached_block_is_served_whole_while_the_policy_refuses_everything() {
    let h = setup(4).await;
    h.reader
        .get(0, GetOptions::default())
        .await
        .unwrap()
        .unwrap();
    h.requests.lock().unwrap().clear();
    let calls = Arc::new(Mutex::new(0usize));
    let seen = calls.clone();
    let server = guarded_server(
        h.reader.clone(),
        policy(move |_index, _cost| {
            *seen.lock().unwrap() += 1;
            false
        }),
    )
    .await;
    let target = path(&h.reader, &h.id, "video/mp4");
    let reply = timeout(
        Duration::from_secs(10),
        get(server.local_addr(), &target, Some("bytes=0-4095")),
    )
    .await
    .unwrap();
    assert_eq!(reply.status, 206, "{:?}", reply.headers);
    assert_eq!(reply.body, block_bytes(&h, 0));
    assert_eq!(
        *calls.lock().unwrap(),
        0,
        "cached read consulted the policy"
    );
    assert!(
        h.requests.lock().unwrap().is_empty(),
        "cached read hit the network"
    );
    eprintln!(
        "CACHED PLAYBACK: status={} body={} bytes, policy calls={}, peer block requests={:?}",
        reply.status,
        reply.body.len(),
        *calls.lock().unwrap(),
        h.requests.lock().unwrap()
    );
    server.close().await;
}

/// LOCAL SEEK: a stream opening at a mid-blob offset resolves the seek locally
/// and serves the cached block even while the policy refuses everything.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_seek_and_cached_block_bypass_a_refusing_policy() {
    let h = setup(4).await;
    h.reader
        .get(2, GetOptions::default())
        .await
        .unwrap()
        .unwrap();
    h.requests.lock().unwrap().clear();
    let calls = Arc::new(Mutex::new(0usize));
    let seen = calls.clone();
    let server = guarded_server(
        h.reader.clone(),
        policy(move |_index, _cost| {
            *seen.lock().unwrap() += 1;
            false
        }),
    )
    .await;
    let target = path(&h.reader, &h.id, "video/mp4");
    let reply = timeout(
        Duration::from_secs(10),
        get(server.local_addr(), &target, Some("bytes=8192-12287")),
    )
    .await
    .unwrap();
    assert_eq!(reply.status, 206, "{:?}", reply.headers);
    assert_eq!(reply.body, block_bytes(&h, 2));
    assert_eq!(*calls.lock().unwrap(), 0, "local seek consulted the policy");
    assert!(
        h.requests.lock().unwrap().is_empty(),
        "local seek hit the network"
    );
    eprintln!(
        "LOCAL SEEK: status={} body={} bytes, policy calls={}, peer block requests={:?}",
        reply.status,
        reply.body.len(),
        *calls.lock().unwrap(),
        h.requests.lock().unwrap()
    );
    server.close().await;
}

/// METADATA COST: once the core's tree knows the block, the cost the policy is
/// handed is that block's own `byte_range` length plus its padding, not the
/// conservative allowance for the whole core.
#[tokio::test(flavor = "multi_thread")]
async fn the_policy_receives_the_blocks_own_size_once_the_tree_knows_it() {
    let h = setup(4).await;
    warm_tree(&h).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();
    // Allow everything: only the cost computation can decide.
    let server = guarded_server(
        h.reader.clone(),
        policy(move |index, cost| {
            sink.lock().unwrap().push((index, cost));
            true
        }),
    )
    .await;
    let target = path(&h.reader, &h.id, "video/mp4");
    let reply = timeout(
        Duration::from_secs(10),
        get(server.local_addr(), &target, Some("bytes=0-4095")),
    )
    .await
    .unwrap();
    assert_eq!(reply.status, 206, "{:?}", reply.headers);
    assert_eq!(reply.body, block_bytes(&h, 0));
    let (_, len) = h.reader.byte_range(0).unwrap();
    let payload = len + h.reader.padding() as u64;
    let costs = seen.lock().unwrap().clone();
    let cost = costs
        .iter()
        .find_map(|(index, cost)| (*index == 0).then_some(*cost).flatten())
        .expect("no cost was passed for block 0");
    assert!(
        cost >= payload,
        "cost {cost} did not cover the block's own bytes {payload}: {costs:?}"
    );
    // The same policy on a core whose tree is still unknown is handed the
    // core-wide allowance instead. Both costs carry the same metadata, so the
    // difference is the rest of the core: this cost is the block's own size.
    let cold = setup(4).await;
    let cold_cost = Arc::new(Mutex::new(None));
    let record = cold_cost.clone();
    let cold_server = guarded_server(
        cold.reader.clone(),
        policy(move |index, cost| {
            if index == 0 {
                *record.lock().unwrap() = cost;
            }
            true
        }),
    )
    .await;
    let cold_target = path(&cold.reader, &cold.id, "video/mp4");
    let cold_reply = timeout(
        Duration::from_secs(10),
        get(cold_server.local_addr(), &cold_target, Some("bytes=0-4095")),
    )
    .await
    .unwrap();
    assert_eq!(cold_reply.status, 206, "{:?}", cold_reply.headers);
    let allowance = cold_cost.lock().unwrap().expect("no cold cost");
    assert!(
        allowance > cost + BLOCK as u64,
        "cold allowance {allowance} did not exceed this cost {cost} by the rest of the core"
    );
    cold_server.close().await;
    eprintln!(
        "METADATA COST: policy saw {costs:?}, block byte_range={:?} padding={}, cold allowance={allowance}",
        h.reader.byte_range(0),
        h.reader.padding()
    );
    server.close().await;
}

/// NEAR-FULL: a room one byte short of the block's own admitted cost refuses the
/// download, and the peer is never asked for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_room_one_byte_short_refuses_and_never_requests() {
    let h = setup(4).await;
    warm_tree(&h).await;
    let (_, len) = h.reader.byte_range(0).unwrap();
    let cost = len + h.reader.padding() as u64;
    let costs = Arc::new(Mutex::new(Vec::new()));
    let sink = costs.clone();
    let in_flight = InFlight::new();
    let reservation = in_flight.clone();
    // One byte less than the block's own cost: the room cannot fit it.
    let room = cost - 1;
    let server = reserved_server(
        h.reader.clone(),
        Arc::new(move |index, cost, flight| {
            sink.lock().unwrap().push((index, cost));
            let cost = cost?;
            flight.reserve(cost, room).then_some(cost)
        }),
        in_flight,
    )
    .await;
    let target = path(&h.reader, &h.id, "video/mp4");
    let reply = timeout(
        Duration::from_secs(10),
        get(server.local_addr(), &target, None),
    )
    .await
    .unwrap();
    assert_eq!(reply.status, 507, "{:?}", reply.headers);
    assert!(reply.body.is_empty(), "refusal carried a body");
    assert_eq!(
        costs.lock().unwrap().clone(),
        vec![(0, Some(cost))],
        "the policy was not handed the block's own cost"
    );
    assert_eq!(reservation.total(), 0, "a refused block left a reservation");
    assert!(
        h.requests.lock().unwrap().is_empty(),
        "a refused download was requested from the peer: {:?}",
        h.requests.lock().unwrap()
    );
    eprintln!(
        "NEAR-FULL: status={} room={} cost={} in-flight={} peer block requests={:?}",
        reply.status,
        room,
        cost,
        reservation.total(),
        h.requests.lock().unwrap()
    );
    server.close().await;
}

/// TWO SIMULTANEOUS MISSES: one room shared by two streams. While the first
/// stream holds its pre-flight, the second stream's miss is refused; once the
/// first lands, the room is free again. The in-flight total never exceeds it.
#[tokio::test(flavor = "multi_thread")]
async fn two_misses_share_one_room_and_only_one_fits() {
    let h = setup(4).await;
    let in_flight = InFlight::new();
    let reservation = in_flight.clone();
    let costs = Arc::new(Mutex::new(Vec::new()));
    let room = Arc::new(Mutex::new(None));
    let (record, sink) = (room.clone(), costs.clone());
    let policy = move |index: u64, cost: Option<u64>, flight: &InFlight| {
        sink.lock().unwrap().push((index, cost));
        let cost = cost?;
        let known = *record.lock().unwrap();
        let room = match known {
            Some(room) => room,
            None => {
                *record.lock().unwrap() = Some(cost);
                cost
            }
        };
        flight.reserve(cost, room).then_some(cost)
    };
    let options = StreamOptions {
        window_bytes: 0,
        ..Default::default()
    };
    let mut first = ByteStream::open_reserved(
        &h.reader,
        h.id,
        options.clone(),
        RequestBag::new(),
        Arc::new(policy.clone()),
        in_flight.clone(),
    )
    .await
    .unwrap();
    let mut second = ByteStream::open_reserved(
        &h.reader,
        h.id,
        options,
        RequestBag::new(),
        Arc::new(policy),
        in_flight.clone(),
    )
    .await
    .unwrap();
    // The first stream reserves the whole room before it fetches anything.
    first.admit_next().unwrap();
    let held = reservation.total();
    assert_eq!(
        Some(held),
        *room.lock().unwrap(),
        "the first pre-flight did not hold the room"
    );
    // The second stream's miss cannot fit beside it.
    assert!(
        second.admit_next().is_err(),
        "a second miss was admitted into the same room"
    );
    assert_eq!(
        reservation.total(),
        held,
        "the refused miss changed the in-flight total"
    );
    // The first stream's block lands and releases the room.
    let block = first.next().await.unwrap().unwrap();
    assert_eq!(block.to_vec(), block_bytes(&h, 0));
    assert_eq!(reservation.total(), 0, "the room was not released");
    eprintln!(
        "TWO SIMULTANEOUS MISSES: room={:?} in-flight={} policy calls={:?} peer block requests={:?}",
        room.lock().unwrap(),
        reservation.total(),
        costs.lock().unwrap(),
        h.requests.lock().unwrap()
    );
}

/// UNKNOWN COST: a block index no core metadata can bound is refused, and the
/// policy sees `None` rather than a guessed size.
#[tokio::test(flavor = "multi_thread")]
async fn an_unbounded_cost_is_refused_instead_of_guessed() {
    let h = setup(4).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();
    // Allow everything: only the missing bound can refuse.
    let server = guarded_server(
        h.reader.clone(),
        policy(move |index, cost| {
            sink.lock().unwrap().push((index, cost));
            true
        }),
    )
    .await;
    let unknown = BlobId {
        block_offset: 8,
        block_length: 1,
        byte_offset: 0,
        byte_length: BLOCK as u64,
    };
    let target = path(&h.reader, &unknown, "video/mp4");
    let reply = timeout(
        Duration::from_secs(10),
        get(server.local_addr(), &target, None),
    )
    .await
    .unwrap();
    assert_eq!(reply.status, 507, "{:?}", reply.headers);
    assert!(reply.body.is_empty());
    let costs = seen.lock().unwrap().clone();
    assert!(
        costs.contains(&(8, None)),
        "unknown cost was not passed to the policy: {costs:?}"
    );
    assert!(
        h.requests.lock().unwrap().is_empty(),
        "an unbounded download was requested from the peer"
    );
    eprintln!(
        "UNBOUNDED COST: status={} policy saw {costs:?}, peer block requests={:?}",
        reply.status,
        h.requests.lock().unwrap()
    );
    server.close().await;
}

/// STALE PRE-FLIGHT: a decision taken before the body belongs to the block it
/// was made for. If that block lands from another stream in between, the next
/// uncached block is admitted on its own instead of on the stale decision.
#[tokio::test(flavor = "multi_thread")]
async fn a_cached_preflight_is_not_reused_for_the_next_block() {
    let h = setup(4).await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sink = calls.clone();
    let mut stream = ByteStream::open_guarded(
        &h.reader,
        h.id,
        StreamOptions {
            window_bytes: 0,
            ..Default::default()
        },
        RequestBag::new(),
        Arc::new(move |index, _cost| {
            sink.lock().unwrap().push(index);
            true
        }),
    )
    .await
    .unwrap();
    // Block 0 is uncached, so the pre-flight decides for it.
    stream.admit_next().unwrap();
    // Another stream caches block 0 before this stream reads it.
    h.reader
        .session(true)
        .get(0, GetOptions::default())
        .await
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(
        first.to_vec(),
        block_bytes(&h, 0),
        "block 0 did not come from the cache"
    );
    // Block 1 is uncached and must be admitted on its own.
    let second = stream.next().await.unwrap().unwrap();
    assert_eq!(
        second.to_vec(),
        block_bytes(&h, 1),
        "block 1 was not served"
    );
    assert_eq!(
        calls.lock().unwrap().clone(),
        vec![0, 1],
        "the stale pre-flight carried over to the next block"
    );
    eprintln!(
        "STALE PRE-FLIGHT: policy calls={:?} peer block requests={:?}",
        calls.lock().unwrap(),
        h.requests.lock().unwrap()
    );
}
