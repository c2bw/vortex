//! What the queries on one open file share.
//!
//! Upstream can keep the readers of a file between scans, and with them the dictionaries and zone
//! maps that they have read. It never drops any while the file is open, so a scan of a large file
//! would collect all of its dictionaries. Here the readers are let go each time the file has been
//! read for a while. What they keep is part of what was read, so that bounds it, and reading that
//! much takes far longer than building readers again.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use futures::future::BoxFuture;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::Alignment;
use vortex::error::VortexResult;
use vortex::file::{SegmentSpec, VortexFile};
use vortex::io::{CoalesceConfig, VortexReadAt};
use vortex::layout::LayoutReaderRef;
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

/// Bytes read from a file before its readers are let go.
const MAX_READ: u64 = 16 * 1024 * 1024;
/// What each read counts for beside its bytes. A dictionary can decode to far more than it takes
/// in the file, and this limits how many there are.
const READ_COST: u64 = 64 * 1024;

/// An open file and the readers that its queries share.
///
/// A query takes the readers to start its reads and does not keep them, or it would keep all that
/// they have read until it ends.
pub struct Readers {
    file: Arc<VortexFile>,
    current: Mutex<Option<LayoutReaderRef>>,
}

impl Readers {
    /// Readers that last until this is dropped.
    pub fn new(file: Arc<VortexFile>) -> Arc<Self> {
        let current = Mutex::new(None);
        Arc::new(Self { file, current })
    }

    pub fn file(&self) -> &Arc<VortexFile> {
        &self.file
    }

    pub fn get(&self) -> VortexResult<LayoutReaderRef> {
        if let Some(reader) = &*self.lock() {
            return Ok(reader.clone());
        }
        let new = self.file.layout_reader()?;
        Ok(self.lock().get_or_insert(new).clone())
    }

    fn lock(&self) -> MutexGuard<'_, Option<LayoutReaderRef>> {
        self.current.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Counts the reads of a file since its readers were new.
#[derive(Default)]
pub struct Reads {
    bytes: AtomicU64,
    readers: OnceLock<Weak<Readers>>,
}

impl Reads {
    /// Shares the readers of `file` for as long as these reads stay within the bound.
    pub fn share(&self, file: VortexFile) -> Arc<Readers> {
        let readers = Readers::new(Arc::new(file));
        let _ = self.readers.set(Arc::downgrade(&readers));
        readers
    }

    pub fn add(&self, bytes: u64) {
        let bytes = bytes.saturating_add(READ_COST);
        let before = self.bytes.fetch_add(bytes, Ordering::Relaxed);
        if before < MAX_READ
            && before.saturating_add(bytes) >= MAX_READ
            && let Some(readers) = self.readers.get().and_then(Weak::upgrade)
        {
            let old = readers.lock().take();
            self.bytes.store(0, Ordering::Relaxed);
            drop(old);
        }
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
