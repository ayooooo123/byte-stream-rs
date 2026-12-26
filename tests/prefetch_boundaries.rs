//! The prefetch window's end follows the blob's real block boundaries, and opening
//! never waits on a peer to place it.

use std::time::Duration;

use byte_stream::{ByteStream, StreamOptions};
use hyperblobs::{BlobId, Blobs};
use hypercore::crypto::KeyPair;
use hypercore::storage::Store;
use hypercore::{Core, CoreOptions, RequestBag};
use tokio::time::timeout;

/// Writes `data` as `block_size` blocks of a fresh writable core, all blocks local.
async fn writable_blob(
    seed: u8,
    block_size: usize,
    data: &[u8],
) -> (tempfile::TempDir, Core, BlobId) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let core = Core::open(
        &store,
        CoreOptions {
            key_pair: Some(KeyPair::from_seed(&[seed; 32])),
            ..Default::default()
        },
    )
    .unwrap();
    let id = Blobs::new(core.clone(), block_size)
        .put(data)
        .await
        .unwrap();
    (dir, core, id)
}

/// The window ends at the block holding the last requested byte, from the real block
/// boundaries: a 512 KiB size shortcut reads a 450 KiB request as one 512 KiB block and
/// skips block 1, which the request actually needs.
#[tokio::test]
async fn prefetch_window_reaches_a_block_the_size_shortcut_missed() {
    // Three 400 KiB blocks: the 450 KiB request's last byte is in block 1.
    let data = vec![0u8; 3 * 400 * 1024];
    let (_dir, core, id) = writable_blob(11, 400 * 1024, &data).await;
    core.clear(1, 3).await.unwrap();
    assert!(core.has(0) && !core.has(1));
    let stream = ByteStream::open(
        &core,
        id,
        StreamOptions {
            start: 0,
            length: Some(450 * 1024),
            window_bytes: 1 << 20,
            active: true,
        },
        RequestBag::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        stream.window(),
        Some((0, 2)),
        "the last requested byte is in block 1, so the window must request it"
    );
}

/// The window stops at the block holding the last requested byte: with 600 + 300 KiB
/// blocks a 550 KiB request ends inside block 0, so a 512 KiB size shortcut over-reads
/// block 1 while the real boundary prefetches nothing.
#[tokio::test]
async fn prefetch_window_stops_at_the_block_holding_the_last_byte() {
    // 900 KiB at a 600 KiB block size: blocks 0 (600 KiB) and 1 (300 KiB).
    let data = vec![0u8; 900 * 1024];
    let (_dir, core, id) = writable_blob(12, 600 * 1024, &data).await;
    core.clear(1, 2).await.unwrap();
    assert!(core.has(0) && !core.has(1));
    let opts = StreamOptions {
        length: Some(550 * 1024),
        window_bytes: 1 << 20,
        ..Default::default()
    };
    let local = ByteStream::open(&core, id, opts.clone(), RequestBag::new())
        .await
        .unwrap();
    assert_eq!(local.window(), None);

    // Keep the sibling block so the local tree still proves the end of the range.
    let (_dir, core, id) = writable_blob(14, 600 * 1024, &data).await;
    core.clear(0, 1).await.unwrap();
    let missing = ByteStream::open(&core, id, opts, RequestBag::new())
        .await
        .unwrap();
    assert_eq!(missing.window(), Some((0, 1)));
}

/// A ranged read whose last byte is past the local tree must not prefetch the whole blob:
/// the end block is unknown, so the window fails closed and requests nothing ahead.
#[tokio::test]
async fn an_unresolved_end_does_not_prefetch_the_whole_blob() {
    // The size also fits three 512 KiB chunks, but the reader has no tree to prove it.
    let data = vec![3u8; 3 * 400 * 1024];
    let (_writer_dir, writer, id) = writable_blob(21, 400 * 1024, &data).await;
    let reader_dir = tempfile::tempdir().unwrap();
    let reader_store = Store::open(reader_dir.path()).unwrap();
    let reader = Core::open(
        &reader_store,
        CoreOptions {
            key: Some(*writer.key()),
            ..Default::default()
        },
    )
    .unwrap();
    let _hold = reader.session(true);
    assert_eq!(reader.seek(8 * 4096 - 1, false).await.unwrap(), None);
    let stream = timeout(
        Duration::from_secs(2),
        ByteStream::open(
            &reader,
            id,
            StreamOptions {
                length: Some(8 * 4096),
                window_bytes: 1 << 20,
                ..Default::default()
            },
            RequestBag::new(),
        ),
    )
    .await
    .expect("open waited for the end of a sparse range")
    .unwrap();
    assert_eq!(
        stream.window(),
        None,
        "an unresolved end must not prefetch past the read"
    );
}

/// Opening does not wait on a peer to place the window's end: with blocks 2-3 cleared
/// and no peers, the already-local first 8 KiB must still open and read.
#[tokio::test]
async fn opening_does_not_wait_for_a_peer_to_place_the_window_end() {
    let data = vec![0u8; 4 * 4096];
    let (_dir, core, id) = writable_blob(13, 4096, &data).await;
    core.clear(2, 4).await.unwrap();
    assert!(core.has(1) && !core.has(2));
    let mut stream = timeout(
        Duration::from_secs(2),
        ByteStream::open(
            &core,
            id,
            StreamOptions {
                start: 0,
                length: Some(3 * 4096),
                window_bytes: 1 << 20,
                active: true,
            },
            RequestBag::new(),
        ),
    )
    .await
    .expect("open waited on a peer for the end block")
    .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    let second = stream.next().await.unwrap().unwrap();
    assert_eq!(
        first.len() + second.len(),
        8 * 1024,
        "the local prefix must stay readable"
    );
}
