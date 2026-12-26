#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

pub mod server;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use hyperblobs::BlobId;
use hypercore::{Core, CoreError, GetOptions, RequestBag, Session};

pub use hyperblobs;

type Range = Pin<Box<dyn Future<Output = Result<bool, CoreError>> + Send>>;

/// Decides whether one uncached block may be downloaded.
///
/// Called before every demand read that would fetch a block from peers, with
/// the block's index and its cost in stored bytes (see [`block_cost`]). `None`
/// as the cost means no bound exists for that index; such a download is refused,
/// never guessed. This policy only gates a block; see [`ReservedAdmission`] for
/// the mode that also bounds the sum of outstanding downloads.
pub type Admission = Arc<dyn Fn(u64, Option<u64>) -> bool + Send + Sync>;

/// Decides whether one uncached block may be downloaded, and reserves its cost.
///
/// Called with the block's index, its cost in stored bytes, and the stream's
/// in-flight total. To admit a block the policy reserves the cost with
/// [`InFlight::reserve`], in the same critical section as its room check, so the
/// bound is on the sum of the stream's outstanding downloads rather than on each
/// miss alone, and returns the reserved bytes. The stream releases exactly that
/// reservation when the block lands or the fetch fails, so a policy must only
/// report a reservation it actually made. `None` refuses.
pub type ReservedAdmission = Arc<dyn Fn(u64, Option<u64>, &InFlight) -> Option<u64> + Send + Sync>;

/// Bytes admitted but not yet landed, shared by a stream and its policy.
///
/// A policy reserves a block's cost here, in the same critical section as its
/// room check: [`InFlight::reserve`] is a compare-and-swap loop, so two
/// simultaneous misses that fit individually but not together cannot both pass.
#[derive(Clone, Default)]
pub struct InFlight(Arc<AtomicU64>);

impl InFlight {
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically reserves `cost` when the outstanding total plus `cost` still
    /// fits `room`, and reports whether it did.
    pub fn reserve(&self, cost: u64, room: u64) -> bool {
        let mut cur = self.0.load(Ordering::SeqCst);
        loop {
            let Some(next) = cur.checked_add(cost) else {
                return false;
            };
            if next > room {
                return false;
            }
            match self
                .0
                .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return true,
                Err(seen) => cur = seen,
            }
        }
    }

    /// Gives a reservation back; saturating, so a policy that admits without
    /// reserving cannot wrap the total below zero.
    pub fn release(&self, cost: u64) {
        let mut cur = self.0.load(Ordering::SeqCst);
        loop {
            let next = cur.saturating_sub(cost);
            match self
                .0
                .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(seen) => cur = seen,
            }
        }
    }

    /// The outstanding total.
    pub fn total(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// A held reservation. Releases itself on drop, so a fetch the server aborts
/// mid-await (a disconnected client) cannot leak its reservation.
struct Reserved {
    in_flight: InFlight,
    bytes: u64,
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.in_flight.release(self.bytes);
    }
}

/// The stored size of block `index`, from the core's own metadata: the bytes the
/// block occupies plus its encryption padding (hypercore-rs `Core::byte_range`
/// / `padding`).
///
/// When the tree does not know the block's size yet, the cost is the core's
/// total stored bytes: an upper bound on any single block, so admitting it never
/// underestimates. `None` when no bound exists at all, because `index` is not a
/// block of this core; the caller must refuse, never guess.
///
/// The rows a commit writes for the block (its key, the proof's tree nodes, the
/// bitfield page, the head and hints rows) are not part of this cost. The number
/// of tree rows a proof may carry is not bounded by the pinned code: a peer's
/// upgrade appends its `additional_nodes` row for row
/// (hypercore-rs/src/merkle.rs, `verify_upgrade`), so no honest constant exists.
/// Sizing a download against disk room needs storage-level accounting of its
/// own: the store underneath is a log/SST/manifest store
/// (tinyrocks-rs/src/{wal,manifest,sst}.rs), so the bytes it occupies are not a
/// function of the rows one write touches either.
fn block_cost(core: &Core, index: u64) -> Option<u64> {
    let padding = core.padding() as u64;
    let length = core.length();
    if let Ok((_, len)) = core.byte_range(index) {
        return Some(len.saturating_add(padding));
    }
    (index < length).then(|| {
        core.byte_length()
            .saturating_add(length.saturating_mul(padding))
    })
}

/// Whether the policy admits `index`, whose cost must have a bound.
fn admitted(admission: &Admission, core: &Core, index: u64) -> bool {
    let cost = block_cost(core, index);
    admission(index, cost) && cost.is_some()
}

/// Reserves `index`'s cost for `in_flight`, or `None` when the cost has no bound
/// or the policy refused. The policy reserves the cost itself, in the same
/// critical section as its room check.
fn reserved(
    admission: &ReservedAdmission,
    in_flight: &InFlight,
    core: &Core,
    index: u64,
) -> Option<Reserved> {
    let cost = block_cost(core, index);
    let bytes = admission(index, cost, in_flight)?;
    cost?;
    Some(Reserved {
        in_flight: in_flight.clone(),
        bytes,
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

/// How a guarded stream admits an uncached block.
#[derive(Clone)]
enum Gate {
    /// Consulted per block; holds no reservation.
    Plain(Admission),
    /// Consulted per block; reserves the cost for the stream's in-flight total.
    Reserved(ReservedAdmission, InFlight),
}

/// A pre-flight decision, reused by the next `next` so the policy is consulted
/// once per uncached block. The reservation is held for its `Drop`, never read.
#[allow(dead_code)]
enum Preflight {
    Allowed,
    Reserved(Reserved),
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
    gate: Option<Gate>,
    /// The decision held for the next block, taken by a pre-flight
    /// [`ByteStream::admit_next`]; released when the block lands, the fetch
    /// fails, or the stream drops.
    preflight: Option<Preflight>,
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
        Self::open_with(core, id, opts, bag, Some(Gate::Plain(admission))).await
    }

    /// Like [`ByteStream::open_guarded`], but `admission` also reserves each
    /// admitted block's cost in `in_flight`, so the bound covers the sum of the
    /// stream's outstanding downloads. Pass the same `in_flight` the policy
    /// holds, so simultaneous streams share the bound.
    pub async fn open_reserved(
        core: &Core,
        id: BlobId,
        opts: StreamOptions,
        bag: RequestBag,
        admission: ReservedAdmission,
        in_flight: InFlight,
    ) -> Result<Self, CoreError> {
        Self::open_with(
            core,
            id,
            opts,
            bag,
            Some(Gate::Reserved(admission, in_flight)),
        )
        .await
    }

    async fn open_with(
        core: &Core,
        id: BlobId,
        opts: StreamOptions,
        bag: RequestBag,
        gate: Option<Gate>,
    ) -> Result<Self, CoreError> {
        id.fits(core)?;
        let guarded = gate.is_some();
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
            gate,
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
    /// uncached one only when the policy admits its cost and, in the reserved
    /// mode, the reservation fits. A refusal here is before any response body,
    /// so the server can answer 507. An admitted block's reservation is held in
    /// the stream and released when the block lands, when the fetch fails, or on
    /// drop.
    pub fn admit_next(&mut self) -> Result<(), CoreError> {
        let Some(gate) = self.gate.clone() else {
            return Ok(());
        };
        if self.remaining == 0 || self.index >= self.block_end {
            return Ok(());
        }
        if self.session.core().get_local(self.index)?.is_some() {
            return Ok(());
        }
        let decision = match gate {
            Gate::Plain(admission) => {
                admitted(&admission, self.session.core(), self.index).then_some(Preflight::Allowed)
            }
            Gate::Reserved(admission, in_flight) => {
                reserved(&admission, &in_flight, self.session.core(), self.index)
                    .map(Preflight::Reserved)
            }
        };
        match decision {
            Some(decision) => {
                self.preflight = Some(decision);
                Ok(())
            }
            None => Err(refused()),
        }
    }

    /// The next chunk, or `None` once the range is done.
    pub async fn next(&mut self) -> Result<Option<Bytes>, CoreError> {
        if self.remaining == 0 || self.index >= self.block_end {
            self.window = None;
            return Ok(None);
        }
        self.advance_window();
        // Cached blocks are served without admission; an uncached block is
        // consulted with its cost on every miss, first fetch included. A
        // reservation is held across the fetch, so a task aborted mid-await
        // cannot leak it.
        let mut local = None;
        let mut held = None;
        if let Some(gate) = self.gate.clone() {
            // The pre-flight belongs to the index it was decided for: take it
            // here, before the local check, so a block another stream cached in
            // between does not carry the decision on to the next block.
            let preflight = self.preflight.take();
            local = self.session.core().get_local(self.index)?;
            if local.is_none() {
                held = match preflight {
                    Some(preflight) => Some(preflight),
                    None => match gate {
                        Gate::Plain(admission) => {
                            admitted(&admission, self.session.core(), self.index)
                                .then_some(Preflight::Allowed)
                        }
                        Gate::Reserved(admission, in_flight) => {
                            reserved(&admission, &in_flight, self.session.core(), self.index)
                                .map(Preflight::Reserved)
                        }
                    },
                };
                if held.is_none() {
                    return Err(refused());
                }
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
        drop(held);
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
