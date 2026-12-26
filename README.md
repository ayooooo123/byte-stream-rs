# byte-stream-rs

`byte-stream-rs` provides byte-range streaming with a sliding prefetch window over [hyperblobs-rs](../hyperblobs-rs) blobs (like npm [hypercore-byte-stream](https://github.com/holepunchto/hypercore-byte-stream)), plus an HTTP Range server link- and response-compatible with PearTube's `src/blob-server.js`. It is built for Rust P2P applications serving or reading large Hyperblobs media files with bounded memory and leak-free request cancellation.

## Quick Start

```rust,no_run
use byte_stream::{ByteStream, StreamOptions};
use hypercore::RequestBag;

# async fn demo(core: hypercore::Core, id: hyperblobs::BlobId) -> Result<(), hypercore::CoreError> {
let opts = StreamOptions { start: 1 << 20, length: Some(4096), window_bytes: 96 << 20, ..Default::default() };
let bag = RequestBag::new();
let mut s = ByteStream::open(&core, id, opts, bag.clone()).await?;
while let Some(chunk) = s.next().await? {
    // zero-copy slices of the core's blocks
}
# Ok(()) }
```

Requires Rust **1.90+** (2024 edition) and sibling checkouts (`../compact-encoding-rs`, `../hyperblobs-rs`, `../hypercore-id-encoding-rs`, `../hypercore-rs`, `../hypercore-storage-rs`, `../hyperschema-rs`, `../protomux-rs`, `../tinyrocks-rs`, plus `../peeroxide` for tests).

## How It Works

- **Sliding window (`ByteStream`):** With `window_bytes > 0`, one download range covers the blocks ahead of the reader, unless every block of the read's range is already stored locally (whatever the core's writability: a core this device wrote and then cleared keeps its key pair but none of its blocks). The range ends at the block holding the last requested byte, from the blob's real block boundaries; if that block is not resolvable from the local tree, the window fails closed and prefetches nothing ahead. It refills from the reader's position when fewer than a quarter of its blocks remain ahead (at least 16 blocks, at least 8 ahead), registering the next range before cancelling the old one. `bag.destroy(reason)` cancels block and range requests immediately from anywhere; dropping the stream cancels them on its next poll and closes its session.
- **HTTP Range server (`server::BlobServer`):** `BlobServer::bind(addr, opts, resolve)` serves `/?key=<z32|hex>&blob=<z32 blob id>&type=<mime>&token=<t>` with `200`/`206`/`416`, `HEAD`, CORS, and `Content-Security-Policy: sandbox`. Each request registers before opening, runs in a task owning one session and one window, and feeds hyper frames through a bounded 4-block channel (2 MiB for 512 KiB blocks; the 96 MiB download window prefetches into storage, not RAM). `abort_streams` cancels the bag, aborts the task, and drops the session and window immediately—even for paused clients, whose connections it also closes, so hyper drops the body at once instead of holding a socket a client that stopped reading never drains. `streaming_keys` and `stream_progress` match the JS server's cache-eviction hooks. On macOS, accepted sockets inherit a 512 KiB send buffer to avoid repeated partial writes per block.
- **Not ported:** The `anyPort` fallback (callers bind their own address) and resolvers that return only a key (the resolver returns an open `Session` in `Resolved`).

## Deviations from npm

- The HTTP server caps concurrent connections at 256, times out incomplete headers and idle keep-alive connections, compares tokens in constant time, sends `X-Content-Type-Options: nosniff`, and accepts only `video/*`, `audio/*`, `image/*`, or `application/octet-stream` MIME types.
- `ByteStream::open` validates blob IDs against the core before requesting data. A `RequestBag` cannot cancel a seek; abort the opening task to stop one.

## Tests

```sh
cargo test                                         # unit tests
cd tests/js && npm install && cd ../..
cargo test -- --include-ignored                    # adds live JS HyperDHT + abort stress tests (tests/server.rs)
```

`tests/server.rs` writes four blobs via npm `hyperblobs` (uniform 512 KiB blocks, uneven chunks, empty, single block), replicates them over a local HyperDHT testnet (UDX), verifies 75 random ranges plus 206/416 edges, cuts the peer, clears blocks, aborts 80 stalled concurrent requests (half in seek, half mid-body), and checks that zero requests, streams, or sessions leak.

## Benchmarks

```sh
cargo test --release --test throughput -- --ignored --nocapture
```

Measures cached Range serving (256 MiB core, 4 readers × 8 reads; tune with `STREAM_WORKERS` and `STREAM_READERS`, default 4) and uncached 256 MiB HTTP streaming from a Rust or npm Hypercore peer over a local HyperDHT testnet (needs `../hypercore-rs/tests/js` deps). The JS server test also reports first-body-byte latency for a 1-byte seek into an uncached 512 KiB block.

| Workload (Apple Silicon release, 3-run median) | Throughput | Combined CPU (s/GiB) | Process peak RSS |
| --- | ---: | ---: | ---: |
| Cached Range, 4 readers, 1 worker | 1,128 MiB/s | 0.85 | 260–282 MiB |
| Cached Range, 4 readers, 4 workers | 1,365 MiB/s | 1.61 | 230–261 MiB |
| Uncached Rust→Rust (256 MiB, 4 workers, 96 MiB window) | 33.47 MiB/s | 63.92 | 287.6 MiB |
| Uncached Rust→Rust (`STREAM_WINDOW_BYTES=0`, prefetch off) | 23.63 MiB/s | 61.32 | 240.3 MiB |

Measurement notes:

- **CPU & RSS scope:** Cached CPU is combined server and client; uncached CPU includes the native HTTP client and server, and Rust→Rust also includes its in-process seeder. Cached peak RSS includes RocksDB, fixture creation, and client buffers (each client allocates 1 MiB); uncached Rust→Rust peak RSS includes both Rust peers and the HTTP client.
- **Workers & buffers:** More workers improve this loopback workload's throughput, not its CPU efficiency; no extra pool is needed. The server channel holds 4 shared `Bytes` blocks (with up to 1 waiting to enter and 1 being sent, with no per-chunk payload copies). The 96 MiB window is a storage request range, not a second body buffer; no queue or window default was changed.
- **Prefetch trade-off:** Disabling prefetch (`STREAM_WINDOW_BYTES=0`, uncached benchmarks only) cut throughput by 29%, so the 96 MiB window remains the default despite ~47 MiB extra RocksDB/replication process peak RSS.

## License

Dual-licensed under MIT OR Apache-2.0.
