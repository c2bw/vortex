//! What the queries on one open file share.
//!
//! Upstream can keep the readers of a file between scans, and with them the dictionaries and zone
//! maps that they have read. It never drops any while the file is open, so a scan of a large file
//! would leave all of its dictionaries behind. Here the readers are replaced by new ones each time
//! the file has been read for a while. What they keep is part of what was read, so that bounds it,
//! and reading that much takes far longer than building readers again.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use futures::future::BoxFuture;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::Alignment;
use vortex::error::VortexResult;
use vortex::file::{SegmentSpec, VortexFile};
use vortex::io::{CoalesceConfig, VortexReadAt};
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

/// Bytes read from a file before its readers are replaced.
const MAX_READ: u64 = 32 * 1024 * 1024;
/// What each read counts for beside its bytes. A dictionary can decode to far more than it takes
/// in the file, and this limits how many there are.
const READ_COST: u64 = 64 * 1024;

/// An open file, or `None` once it is closed.
pub type Slot = Mutex<Option<Arc<VortexFile>>>;

/// Counts the reads of a file since its readers were new.
#[derive(Default)]
pub struct Reads {
    bytes: AtomicU64,
    file: OnceLock<Weak<Slot>>,
}

impl Reads {
    /// Makes the readers of `file` shared, for as long as these reads stay within the bound.
    pub fn share(&self, file: VortexFile) -> Arc<Slot> {
        let slot = Arc::new(Mutex::new(Some(Arc::new(file.with_caching()))));
        let _ = self.file.set(Arc::downgrade(&slot));
        slot
    }

    pub fn add(&self, bytes: u64) {
        let bytes = bytes.saturating_add(READ_COST);
        let before = self.bytes.fetch_add(bytes, Ordering::Relaxed);
        if before < MAX_READ && before.saturating_add(bytes) >= MAX_READ {
            self.renew();
        }
    }

    /// Gives the next queries new readers. Those that run keep theirs until they end.
    fn renew(&self) {
        let Some(slot) = self.file.get().and_then(Weak::upgrade) else {
            return;
        };
        let mut file = slot.lock().unwrap_or_else(PoisonError::into_inner);
        let old = file
            .as_ref()
            .map(|file| Arc::new(VortexFile::clone(file).with_caching()))
            .and_then(|new| file.replace(new));
        self.bytes.store(0, Ordering::Relaxed);
        drop(file);
        drop(old);
    }
}

/// Counts what is read from a local file, with the gaps between segments that are read at once: a
/// segment keeps the whole read that it came with.
#[derive(Clone)]
pub struct CountedReader {
    pub inner: Arc<dyn VortexReadAt>,
    pub reads: Arc<Reads>,
}

impl VortexReadAt for CountedReader {
    fn uri(&self) -> Option<&Arc<str>> {
        self.inner.uri()
    }

    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        self.inner.coalesce_config()
    }

    fn concurrency(&self) -> usize {
        self.inner.concurrency()
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        self.inner.size()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        self.reads.add(length as u64);
        self.inner.read_at(offset, length, alignment)
    }
}

/// Counts the segments that are taken from a file in memory.
pub struct CountedSegments {
    pub inner: Arc<dyn SegmentSource>,
    pub segments: Arc<[SegmentSpec]>,
    pub reads: Arc<Reads>,
}

impl SegmentSource for CountedSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        if let Some(segment) = self.segments.get(*id as usize) {
            self.reads.add(u64::from(segment.length));
        }
        self.inner.request(id)
    }
}
