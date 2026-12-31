//! What the queries on one open file share.
//!
//! Upstream can keep the readers of a file between scans, and with them the dictionaries and zone
//! maps that they have read. It never drops any while the file is open, so a scan of a large file
//! would collect all of its dictionaries. Here the readers of a file are let go once enough was
//! read with them, and those that were not used for the longest time once all files of the VM
//! together hold too much. They are also let go when a read fails, since they keep the error.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use futures::FutureExt;
use futures::future::BoxFuture;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::file::segments::{FileSegmentSource, RequestMetrics};
use vortex::file::{SegmentSpec, VortexFile};
use vortex::io::runtime::Handle;
use vortex::io::segments::SegmentLocation;
use vortex::io::{CoalesceConfig, VortexReadAt};
use vortex::layout::LayoutReaderRef;
use vortex::layout::segments::{SegmentCache, SegmentFuture, SegmentId, SegmentSource};
use vortex::metrics::DefaultMetricsRegistry;

/// What the readers of one file may hold, by the estimate of `Weight`.
const MAX_FILE: u64 = 16 * 1024 * 1024;
/// What the readers of all open files may hold together.
const MAX_TOTAL: u64 = 64 * 1024 * 1024;
/// Segments up to this size are copied out of a much larger read, which they would keep.
const MAX_COPY: usize = 64 * 1024;

/// What the kept readers of all files hold.
static TOTAL: AtomicU64 = AtomicU64::new(0);
static NEXT_ID: AtomicU64 = AtomicU64::new(0);
/// Counts the uses of kept readers, to tell which were not used for the longest time.
static CLOCK: AtomicU64 = AtomicU64::new(0);
/// The files with kept readers. No other lock is taken while this one is held.
static KEPT: LazyLock<Mutex<HashMap<u64, Weak<Readers>>>> = LazyLock::new(Mutex::default);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The estimated bytes that the kept readers of all files hold.
pub fn held_bytes() -> u64 {
    TOTAL.load(Ordering::Relaxed)
}

/// An object in the storage of a client, which is known by its address.
#[derive(Clone, PartialEq, Eq)]
pub struct Origin {
    pub client: usize,
    pub object: Arc<str>,
}

/// Lets go of the readers of all open files that came from `origin`.
pub fn forget(origin: &Origin) {
    let files: Vec<_> = lock(&KEPT).values().filter_map(Weak::upgrade).collect();
    for file in files {
        if file.origin.as_ref() == Some(origin) {
            file.let_go();
        }
    }
}

/// How the bytes that readers hold follow from the segments that were read with them. It is not
/// known which of those they keep, nor the size after decoding, so this counts all of them.
#[derive(Clone, Copy)]
struct Weight {
    /// Dictionaries of text decode to a few times their size in the file.
    factor: u64,
    /// For each segment. It also limits how many dictionaries that compress very well are held.
    cost: u64,
}

impl Weight {
    fn new(dtype: &DType) -> Self {
        let (factor, cost) = if has_text(dtype) {
            (3, 64 * 1024)
        } else {
            (1, 4 * 1024)
        };
        Self { factor, cost }
    }

    fn of(self, bytes: u64) -> u64 {
        bytes.saturating_mul(self.factor).saturating_add(self.cost)
    }
}

fn has_text(dtype: &DType) -> bool {
    match dtype {
        DType::Null | DType::Bool(_) | DType::Primitive(..) | DType::Decimal(..) => false,
        DType::Struct(fields, _) => fields.fields().any(|field| has_text(&field)),
        DType::List(element, _) | DType::FixedSizeList(element, ..) => has_text(element),
        DType::Extension(extension) => has_text(extension.storage_dtype()),
        _ => true,
    }
}

/// An open file and the readers that its queries share.
///
/// A query takes the readers to start its reads and does not keep them for longer than it has to,
/// or it would keep all that they have read until it ends.
pub struct Readers {
    id: u64,
    file: Arc<VortexFile>,
    /// For a local file. Others have one source of segments for all readers.
    local: Option<Arc<LocalSegments>>,
    /// Whether later queries get the same readers. Otherwise these serve a single query.
    keep: bool,
    origin: Option<Origin>,
    weight: Weight,
    used: AtomicU64,
    current: Mutex<Option<Lease>>,
}

/// Readers that a query uses.
#[derive(Clone)]
pub struct Lease {
    reader: LayoutReaderRef,
    state: Arc<State>,
}

struct State {
    readers: Weak<Readers>,
    weight: Weight,
    held: Mutex<Held>,
    /// How many queries have used the readers.
    queries: AtomicUsize,
    failed: AtomicBool,
}

#[derive(Default)]
struct Held {
    segments: HashSet<u32>,
    bytes: u64,
    /// Whether `TOTAL` has the bytes too.
    counted: bool,
    let_go: bool,
}

/// Tells about readers without keeping them.
pub struct Watch(Arc<State>);

impl Watch {
    /// Whether an error of a query with these readers may come from a read that another query has
    /// started. Readers keep what failed until somebody asks for it, which may be much later.
    pub fn may_fail_for_others(&self) -> bool {
        self.0.failed.load(Ordering::Acquire) && self.0.queries.load(Ordering::Relaxed) > 1
    }
}

impl Lease {
    pub fn reader(&self) -> &LayoutReaderRef {
        &self.reader
    }

    pub fn watch(&self) -> Watch {
        Watch(self.state.clone())
    }

    pub fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }
}

impl Readers {
    fn create(
        file: Arc<VortexFile>,
        local: Option<Arc<LocalSegments>>,
        keep: bool,
        origin: Option<Origin>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            weight: Weight::new(file.dtype()),
            file,
            local,
            keep,
            origin,
            used: AtomicU64::new(0),
            current: Mutex::new(None),
        })
    }

    /// Readers for one query.
    pub fn alone(file: Arc<VortexFile>) -> Arc<Self> {
        Self::create(file, None, false, None)
    }

    /// Other readers of the same file for one query.
    pub fn apart(&self) -> Arc<Self> {
        Self::create(self.file.clone(), self.local.clone(), false, None)
    }

    /// Readers that stay for later queries, within the bounds.
    pub fn kept(file: VortexFile, origin: Option<Origin>) -> Arc<Self> {
        Self::create(Arc::new(file), None, true, origin)
    }

    /// The same for a local file.
    pub fn kept_local(file: VortexFile, local: LocalSegments) -> Arc<Self> {
        Self::create(Arc::new(file), Some(Arc::new(local)), true, None)
    }

    pub fn file(&self) -> &Arc<VortexFile> {
        &self.file
    }

    /// The readers for a query that begins.
    pub fn get(self: &Arc<Self>) -> VortexResult<Lease> {
        self.renew(None)
    }

    /// The readers for a query that goes on, which are `lease` unless those were let go.
    pub fn renew(self: &Arc<Self>, lease: Option<Lease>) -> VortexResult<Lease> {
        if self.keep {
            let now = CLOCK.fetch_add(1, Ordering::Relaxed);
            self.used.store(now, Ordering::Relaxed);
        }
        let mut current = lock(&self.current);
        let next = match &*current {
            Some(next) => next.clone(),
            None => {
                let next = self.open()?;
                *current = Some(next.clone());
                if self.keep {
                    // While `current` is locked, so that no one can let go of it in between.
                    lock(&KEPT).insert(self.id, Arc::downgrade(self));
                }
                next
            }
        };
        drop(current);
        if !lease.is_some_and(|lease| lease.is(&next)) {
            next.state.queries.fetch_add(1, Ordering::Relaxed);
        }
        Ok(next)
    }

    fn open(self: &Arc<Self>) -> VortexResult<Lease> {
        let state = Arc::new(State {
            readers: Arc::downgrade(self),
            weight: self.weight,
            held: Mutex::new(Held {
                counted: self.keep,
                ..Held::default()
            }),
            queries: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
        });
        let source = WatchedSegments {
            inner: match &self.local {
                Some(local) => local.open(),
                None => self.file.segment_source(),
            },
            segments: self.file.footer().segment_map().clone(),
            state: state.clone(),
        };
        let file = self.file.as_ref().clone();
        let reader = file.with_segment_source(Arc::new(source)).layout_reader()?;
        Ok(Lease { reader, state })
    }

    /// Later queries get new readers. Those that run keep what they have.
    pub fn let_go(&self) {
        let old = lock(&self.current).take();
        self.release(old);
    }

    /// Notes that a read has failed that any of the readers may be waiting for.
    fn failed(&self) {
        let old = lock(&self.current).take();
        if let Some(old) = &old {
            old.state.failed.store(true, Ordering::Release);
        }
        self.release(old);
    }

    /// Lets go of the readers with this state, if they are still the current ones.
    fn retire(&self, state: &Arc<State>) {
        let old = lock(&self.current).take_if(|lease| Arc::ptr_eq(&lease.state, state));
        self.release(old);
    }

    fn release(&self, old: Option<Lease>) {
        let Some(old) = old else {
            return;
        };
        old.state.let_go();
        if self.keep {
            crate::allocator::freed();
        }
    }
}

impl Drop for Readers {
    fn drop(&mut self) {
        if self.keep {
            lock(&KEPT).remove(&self.id);
            self.let_go();
        }
    }
}

impl State {
    /// Counts a segment that is read. Only the first time, as reading it again adds nothing.
    fn add(self: &Arc<Self>, segment: u32, bytes: u64) {
        let mut held = lock(&self.held);
        if held.let_go || !held.segments.insert(segment) {
            return;
        }
        let bytes = self.weight.of(bytes);
        held.bytes = held.bytes.saturating_add(bytes);
        let full = held.bytes >= MAX_FILE;
        let total = if held.counted {
            TOTAL.fetch_add(bytes, Ordering::Relaxed) + bytes
        } else {
            0
        };
        drop(held);
        if full && let Some(readers) = self.readers.upgrade() {
            readers.retire(self);
        } else if total > MAX_TOTAL {
            let_go_oldest();
        }
    }

    fn let_go(&self) {
        let mut held = lock(&self.held);
        held.let_go = true;
        held.segments = HashSet::new();
        if std::mem::take(&mut held.counted) {
            TOTAL.fetch_sub(held.bytes, Ordering::Relaxed);
        }
    }

    fn failed(self: &Arc<Self>) {
        self.failed.store(true, Ordering::Release);
        if let Some(readers) = self.readers.upgrade() {
            readers.retire(self);
        }
    }
}

/// Lets go of readers until the rest is within the bound for all files.
fn let_go_oldest() {
    while TOTAL.load(Ordering::Relaxed) > MAX_TOTAL {
        let oldest = {
            let mut kept = lock(&KEPT);
            // Those of files that are being closed are let go by that. No strong reference may
            // be dropped here, as it could be the last one, which takes the lock again.
            let files: Vec<_> = kept.values().filter_map(Weak::upgrade).collect();
            let oldest = files
                .iter()
                .min_by_key(|file| file.used.load(Ordering::Relaxed))
                .cloned();
            if let Some(oldest) = &oldest {
                kept.remove(&oldest.id);
            }
            drop(kept);
            oldest
        };
        let Some(oldest) = oldest else {
            return;
        };
        oldest.let_go();
    }
}

/// The segments of a file for some readers. Counts what they read, and lets go of them when that
/// fails.
struct WatchedSegments {
    inner: Arc<dyn SegmentSource>,
    segments: Arc<[SegmentSpec]>,
    state: Arc<State>,
}

impl SegmentSource for WatchedSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        if let Some(segment) = self.segments.get(*id as usize) {
            self.state.add(*id, u64::from(segment.length));
        }
        let (data, state) = (self.inner.request(id), self.state.clone());
        async move {
            match data.await {
                Ok(data) => Ok(own(data)),
                Err(error) => {
                    state.failed();
                    Err(error)
                }
            }
        }
        .boxed()
    }
}

/// Copies a small segment that keeps a much larger read, such as statistics that stay.
fn own(data: BufferHandle) -> BufferHandle {
    match data.as_host_opt() {
        Some(bytes)
            if bytes.len() <= MAX_COPY
                && bytes.backing_capacity() > bytes.len().saturating_mul(2) =>
        {
            BufferHandle::new_host(bytes.detach())
        }
        _ => data,
    }
}

/// Learns of the failed reads of a file. A query that is cancelled leaves reads behind, whose
/// errors nobody sees until a later query asks its readers for the same data.
#[derive(Clone, Default)]
pub struct Failures(Arc<OnceLock<Weak<Readers>>>);

impl Failures {
    pub fn watch(&self, readers: &Arc<Readers>) {
        let _ = self.0.set(Arc::downgrade(readers));
    }

    /// To be called before anyone can see the error.
    pub fn add(&self) {
        if let Some(readers) = self.0.get().and_then(Weak::upgrade) {
            readers.failed();
        }
    }
}

/// Opens sources for the segments of a local file.
///
/// A source of upstream gives a read that anyone still holds to all who ask for its segment, also
/// after it has failed. New readers therefore need a new source, or they get the errors of those
/// that a running query holds.
pub struct LocalSegments {
    reader: WatchedReader,
    locations: Arc<[SegmentLocation]>,
    metrics: RequestMetrics,
    handle: Handle,
    /// The segments that were read with the footer.
    opened: Arc<HashMap<SegmentId, ByteBuffer>>,
}

impl LocalSegments {
    /// `opened` is the cache that `file` was opened with.
    pub fn new(
        file: &VortexFile,
        reader: WatchedReader,
        opened: &OpenedSegments,
        handle: Handle,
    ) -> Self {
        let segments = file.footer().segment_map().iter();
        let locations = segments.map(|segment| SegmentLocation {
            offset: segment.offset,
            length: segment.length,
            alignment: segment.alignment,
        });
        Self {
            reader,
            locations: locations.collect(),
            metrics: RequestMetrics::new(&DefaultMetricsRegistry::default(), Vec::new()),
            handle,
            opened: Arc::new(lock(&opened.0).take().unwrap_or_default()),
        }
    }

    fn open(&self) -> Arc<dyn SegmentSource> {
        Arc::new(LocalSource {
            opened: self.opened.clone(),
            inner: FileSegmentSource::open(
                self.locations.clone(),
                self.reader.clone(),
                self.handle.clone(),
                self.metrics.clone(),
            ),
        })
    }
}

struct LocalSource {
    opened: Arc<HashMap<SegmentId, ByteBuffer>>,
    inner: FileSegmentSource,
}

impl SegmentSource for LocalSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        match self.opened.get(&id) {
            Some(data) => {
                let data = BufferHandle::new_host(data.clone());
                async move { Ok(data) }.boxed()
            }
            None => self.inner.request(id),
        }
    }
}

/// Collects the segments that upstream reads with the footer, and nothing after that.
pub struct OpenedSegments(Mutex<Option<HashMap<SegmentId, ByteBuffer>>>);

impl Default for OpenedSegments {
    fn default() -> Self {
        Self(Mutex::new(Some(HashMap::new())))
    }
}

#[async_trait::async_trait]
impl SegmentCache for OpenedSegments {
    async fn get(&self, _id: SegmentId) -> VortexResult<Option<ByteBuffer>> {
        Ok(None)
    }

    async fn put(&self, id: SegmentId, buffer: ByteBuffer) -> VortexResult<()> {
        if let Some(segments) = &mut *lock(&self.0) {
            segments.insert(id, buffer);
        }
        Ok(())
    }
}

/// Reads a local file.
#[derive(Clone)]
pub struct WatchedReader {
    pub inner: Arc<dyn VortexReadAt>,
    pub failures: Failures,
}

impl VortexReadAt for WatchedReader {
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
        let data = self.inner.read_at(offset, length, alignment);
        let failures = self.failures.clone();
        async move {
            let data = data.await;
            if data.is_err() {
                failures.add();
            }
            data
        }
        .boxed()
    }
}
