#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

pub mod server;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use hyperblobs::BlobId;
use hypercore::{Core, CoreError, GetOptions, RequestBag, Session};

pub use hyperblobs;

type Range = Pin<Box<dyn Future<Output = Result<bool, CoreError>> + Send>>;

/// Decides whether one uncached block may be downloaded.
///
/// Called before every demand read that would fetch a block from peers, with
/// the block's index and its cost in stored bytes: the core's own
/// `byte_range(index)` length plus its encryption `padding()`, the bytes the
/// block occupies on the wire. When the core's tree cannot report the block yet,
/// the cost is a conservative allowance instead. `None` means no bound exists
/// for that index; such a download is refused, never guessed.
pub type Admission = Arc<dyn Fn(u64, Option<u64>) -> bool + Send + Sync>;

/// The stored size of block `index`, from the core's own metadata.
///
/// The core's `byte_range(index)` length plus its `padding()` when the tree
/// knows the block, otherwise a conservative allowance: the core's total stored
/// bytes, an upper bound on any single block. `None` when `index` is not a block
/// of this core, where no bound exists.
fn block_cost(core: &Core, index: u64) -> Option<u64> {
    let padding = core.padding() as u64;
    if let Ok((_, len)) = core.byte_range(index) {
        return Some(len.saturating_add(padding));
    }
    (index < core.length()).then(|| {
        core.byte_length()
            .saturating_add(core.length().saturating_mul(padding))
    })
}

/// A download the admission policy refused: the stream errors instead of
/// silently ending, so a partial response never looks complete.
fn refused() -> CoreError {
    CoreError::CancelledWithReason("download refused by admission policy".into())
}

#[derive(Clone, Debug)]
pub struct StreamOptions {
    /// First byte, relative to the blob.
    pub start: u64,
    /// Bytes to read; `None`: to the end of the blob.
    pub length: Option<u64>,
    /// Bytes to keep requested ahead of the reader; 0 turns prefetch off.
    /// Writable cores never prefetch.
    pub window_bytes: u64,
    /// Whether the stream's session counts as an active session.
    pub active: bool,
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            start: 0,
            length: None,
            window_bytes: 0,
            active: true,
        }
    }
}

struct Window {
    start_block: u64,
    end_block: u64,
    blocks: u64,
    low_water: u64,
    dl_end: u64,
    range: Option<Range>,
}

/// Yields the requested bytes as zero-copy slices of the core's blocks.
pub struct ByteStream {
    session: Session,
    bag: RequestBag,
    index: u64,
    relative: usize,
    remaining: u64,
    block_end: u64,
    read: u64,
    window: Option<Window>,
    admission: Option<Admission>,
    /// Decision from a pre-flight [`ByteStream::admit_next`], reused by the next
    /// `next` so a policy is consulted once per uncached block.
    preflight: Option<bool>,
}

impl ByteStream {
    /// `bag` cancels every block and range request this stream makes, from
    /// anywhere; dropping the stream only cancels them at its next poll.
    ///
    /// `seek` cannot use a request bag. Abort the task that is opening a
    /// stream to end an open stalled in seek.
    pub async fn open(
        core: &Core,
        id: BlobId,
        opts: StreamOptions,
        bag: RequestBag,
    ) -> Result<Self, CoreError> {
        Self::open_with(core, id, opts, bag, None).await
    }

    /// Opens a guarded stream: `admission` is consulted before every uncached
    /// demand read (the first fetch and every later miss), speculative prefetch
    /// is off, and the opening seek stays local so no bytes are fetched that
    /// admission never approved. Cached blocks bypass the policy.
    pub async fn open_guarded(
        core: &Core,
        id: BlobId,
        opts: StreamOptions,
        bag: RequestBag,
        admission: Admission,
    ) -> Result<Self, CoreError> {
        Self::open_with(core, id, opts, bag, Some(admission)).await
    }

    async fn open_with(
        core: &Core,
        id: BlobId,
        opts: StreamOptions,
        bag: RequestBag,
        admission: Option<Admission>,
    ) -> Result<Self, CoreError> {
        id.fits(core)?;
        let guarded = admission.is_some();
        let window_bytes = if guarded { 0 } else { opts.window_bytes };
        let session = core.session(opts.active);
        let start = opts.start;
        let remaining = id
            .byte_length
            .saturating_sub(start)
            .min(opts.length.unwrap_or(u64::MAX));
        let block_end = id.block_end().expect("validated blob id");
        let uniform_512 = id.byte_offset == 0
            && id.block_length > 0
            && id.byte_length.div_ceil(512 * 1024) == id.block_length;
        let mut s = Self {
            session,
            bag,
            index: id.block_offset,
            relative: 0,
            remaining,
            block_end,
            read: 0,
            window: None,
            admission,
            preflight: None,
        };
        if remaining == 0 {
            return Ok(s);
        }
        if start > 0 {
            // A guarded stream seeks locally only: a peer seek would fetch bytes
            // the admission policy never approved.
            let (index, relative) = s
                .session
                .seek(id.byte_offset + start, !guarded)
                .await?
                .ok_or(CoreError::NotFound)?;
            if index < id.block_offset || index >= s.block_end {
                s.remaining = 0;
                return Ok(s);
            }
            s.index = index;
            s.relative = relative as usize;
        }
        if window_bytes > 0 && !s.session.writable() {
            let end_block = if start + remaining >= id.byte_length {
                s.block_end
            } else if uniform_512 {
                (id.block_offset + (start + remaining).div_ceil(512 * 1024)).min(s.block_end)
            } else {
                let last = id.byte_offset + start + remaining - 1;
                match s.session.seek(last, true).await? {
                    Some((i, _)) => (i + 1).min(s.block_end),
                    None => s.block_end,
                }
            };
            // Same sizing as PearTube's blob server: blocks of the blob's mean size, at least 4 KiB.
            let mean = id.byte_length.div_ceil(id.block_length.max(1)).max(4096);
            let blocks = window_bytes.div_ceil(mean).max(16);
            s.window = Some(Window {
                start_block: s.index,
                end_block,
                blocks,
                low_water: 8.max(blocks - 8.max(blocks >> 2)),
                dl_end: s.index,
                range: None,
            });
            s.advance_window();
        }
        Ok(s)
    }

    /// Bytes not yet yielded.
    pub fn remaining(&self) -> u64 {
        self.remaining
    }

    /// The `[start, end)` block range currently requested from peers.
    pub fn window(&self) -> Option<(u64, u64)> {
        let w = self.window.as_ref()?;
        w.range.as_ref()?;
        Some((w.start_block + self.read, w.dl_end))
    }

    fn advance_window(&mut self) {
        let Some(w) = self.window.as_mut() else {
            return;
        };
        let cur = w.end_block.min(w.start_block + self.read);
        if w.range.is_some() && (w.dl_end >= w.end_block || w.dl_end - cur > w.low_water) {
            return;
        }
        let next = w.end_block.min((cur + 1).max(cur + w.blocks));
        if next <= cur {
            return;
        }
        // Register the overlapping next window before the old one is cancelled.
        let prev = w.range.replace(Box::pin(self.session.download_with_bag(
            cur,
            Some(next),
            true,
            self.bag.clone(),
        )));
        w.dl_end = next;
        drop(prev);
    }

    /// Whether the next block can be served: a cached block always can, an
    /// uncached one only when the policy allows its cost. A refusal here is
    /// before any response body, so the server can answer 507.
    pub(crate) fn admit_next(&mut self) -> Result<(), CoreError> {
        let Some(admission) = self.admission.clone() else {
            return Ok(());
        };
        if self.remaining == 0 || self.index >= self.block_end {
            return Ok(());
        }
        let core = self.session.core();
        if core.get_local(self.index)?.is_some() {
            self.preflight = Some(true);
            return Ok(());
        }
        let cost = block_cost(core, self.index);
        let allowed = admission(self.index, cost) && cost.is_some();
        self.preflight = Some(allowed);
        if allowed { Ok(()) } else { Err(refused()) }
    }

    /// The next chunk, or `None` once the range is done.
    pub async fn next(&mut self) -> Result<Option<Bytes>, CoreError> {
        if self.remaining == 0 || self.index >= self.block_end {
            self.window = None;
            return Ok(None);
        }
        self.advance_window();
        // Cached blocks are served without admission; an uncached block is
        // consulted with its cost on every miss, first fetch included.
        let mut local = None;
        if let Some(admission) = self.admission.clone() {
            local = self.session.core().get_local(self.index)?;
            if local.is_none() {
                let allowed = match self.preflight.take() {
                    Some(allowed) => allowed,
                    None => {
                        let cost = block_cost(self.session.core(), self.index);
                        admission(self.index, cost) && cost.is_some()
                    }
                };
                if !allowed {
                    return Err(refused());
                }
            } else {
                self.preflight = None;
            }
        }
        let mut block = match local {
            Some(block) => block,
            None => self
                .session
                .get(
                    self.index,
                    GetOptions {
                        bag: Some(self.bag.clone()),
                        ..Default::default()
                    },
                )
                .await?
                .ok_or(CoreError::NotFound)?,
        };
        if self.relative > 0 {
            block = block.slice(self.relative.min(block.len())..);
            self.relative = 0;
        }
        if (block.len() as u64) > self.remaining {
            block.truncate(self.remaining as usize);
        }
        self.index += 1;
        self.read += 1;
        self.remaining -= block.len() as u64;
        Ok(Some(block))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hypercore::CoreOptions;
    use hypercore::crypto::KeyPair;
    use hypercore::storage::Store;

    #[tokio::test]
    async fn uneven_blocks_seek_for_read_position() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let core = Core::open(
            &store,
            CoreOptions {
                key_pair: Some(KeyPair::from_seed(&[7; 32])),
                ..Default::default()
            },
        )
        .unwrap();
        let blocks = [
            Bytes::from(vec![1; 400 * 1024]),
            Bytes::from(vec![2; 400 * 1024]),
            Bytes::from(vec![3; 400 * 1024]),
        ];
        core.append(&blocks).await.unwrap();
        let id = BlobId {
            block_offset: 0,
            block_length: 3,
            byte_offset: 0,
            byte_length: 3 * 400 * 1024,
        };
        let mut stream = ByteStream::open(
            &core,
            id,
            StreamOptions {
                start: 500 * 1024,
                ..Default::default()
            },
            RequestBag::new(),
        )
        .await
        .unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first[0], 2);
    }
}
