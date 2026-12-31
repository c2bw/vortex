//! Scans that start their row splits as the consumer needs them.
//!
//! Upstream registers the reads of all splits before the first batch, and decodes a fixed number
//! of them at once. That is right for a consumer that takes everything. One that may stop early,
//! at a limit or after a batch, pays for what it never uses. Here the first splits start alone,
//! and each one that is done lets more start.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use futures::StreamExt;
use futures::stream::FuturesOrdered;
use vortex::array::ArrayRef;
use vortex::error::VortexResult;
use vortex::expr::BoundExpression;
use vortex::file::VortexFile;
use vortex::io::runtime::{Handle, Task};
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::scan::repeated_scan::{RepeatedScan, ScanTasks};
use vortex::layout::scan::scan_builder::{ScanBuilder, referenced_field_masks};
use vortex::layout::scan::split_by::SplitBy;

/// How far a scan goes ahead of its consumer, in splits.
#[derive(Clone, Copy, Debug)]
pub struct Ahead {
    /// Splits that start at once.
    pub first: usize,
    /// The most that are in progress or wait for the consumer. Each split doubles the number up to
    /// here, and one without rows raises it at once.
    pub most: usize,
    /// Further splits whose reads are known, so that they can join the reads of others. As many as
    /// may be in progress, if that is more.
    pub known: usize,
}

type Prepared<T> = (RepeatedScan<T>, Vec<u64>);

/// The splits of one scan, in order.
pub struct Splits<T: Send + 'static> {
    handle: Handle,
    prepare: Option<Box<dyn FnOnce() -> VortexResult<Prepared<T>> + Send>>,
    scan: Option<Arc<RepeatedScan<T>>>,
    /// Where splits start and end, and how many have been built.
    bounds: Vec<u64>,
    built: usize,
    /// Each group of splits evaluates the filter on dictionaries and zone maps once, so the groups
    /// of a filtered scan grow. Otherwise they are as small as they can be.
    filtered: bool,
    group: usize,
    waiting: VecDeque<<ScanTasks<T> as IntoIterator>::Item>,
    running: FuturesOrdered<Task<VortexResult<Option<T>>>>,
    now: usize,
    most: usize,
    known: usize,
}

impl<T: Send + 'static> Splits<T> {
    /// Scans the rows of `range`, which is not empty. `map` runs on the workers.
    pub fn new(
        file: &VortexFile,
        filter: Option<&BoundExpression>,
        projection: BoundExpression,
        range: Range<u64>,
        ahead: Ahead,
        map: impl Fn(ArrayRef) -> VortexResult<T> + Send + Sync + 'static,
    ) -> Self {
        let filtered = filter.is_some();
        let (file, filter) = (file.clone(), filter.cloned());
        let handle = file.session().handle();
        let prepare = move || {
            let reader = file.layout_reader()?;
            let fields = referenced_field_masks(&projection, filter.as_ref())?;
            let bounds = SplitBy::default().splits(reader.as_ref(), &range, &fields)?;
            let scan = ScanBuilder::new(file.session().clone(), reader)
                .with_projection(projection)
                .with_some_filter(filter)
                .with_row_range(range)
                .with_natural_splits(bounds.clone().into())
                .map(map)
                .prepare()?;
            Ok((scan, bounds))
        };
        Self {
            handle,
            prepare: Some(Box::new(prepare)),
            scan: None,
            bounds: Vec::new(),
            built: 0,
            filtered,
            group: 0,
            waiting: VecDeque::new(),
            running: FuturesOrdered::new(),
            now: ahead.first.clamp(1, ahead.most.max(1)),
            most: ahead.most.max(1),
            known: ahead.known.max(1),
        }
    }

    /// A scan of no rows.
    pub fn empty(file: &VortexFile) -> Self {
        Self {
            handle: file.session().handle(),
            prepare: None,
            scan: None,
            bounds: Vec::new(),
            built: 0,
            filtered: false,
            group: 0,
            waiting: VecDeque::new(),
            running: FuturesOrdered::new(),
            now: 1,
            most: 1,
            known: 1,
        }
    }

    /// Changes how many splits may be in progress or wait for the consumer.
    pub fn set_most(&mut self, most: usize) {
        self.most = most.max(1);
        self.now = self.now.min(self.most);
    }

    /// Tells that the consumer will need at least so many more splits.
    pub fn need(&mut self, splits: usize) {
        self.now = self.now.max(splits).min(self.most);
    }

    /// Forgets the rest of the scan, and cancels what runs.
    pub fn stop(&mut self) {
        self.prepare = None;
        self.scan = None;
        self.waiting.clear();
        self.running = FuturesOrdered::new();
    }

    /// The next split that has rows. The scan ends after an error. A caller that drops this future
    /// has to drop the scan too.
    pub async fn next(&mut self) -> Option<VortexResult<T>> {
        loop {
            if let Err(error) = self.start().await {
                self.stop();
                return Some(Err(error));
            }
            let split = self.running.next().await?;
            match split {
                // Rows are rare, so the consumer needs many splits.
                Ok(None) => self.now = self.most,
                Ok(Some(rows)) => {
                    self.now = self.now.saturating_mul(2).min(self.most);
                    return Some(Ok(rows));
                }
                Err(error) => {
                    self.stop();
                    return Some(Err(error));
                }
            }
        }
    }

    async fn start(&mut self) -> VortexResult<()> {
        // Walking the layout can take long in a wide file, so it is a task of its own, and so is
        // building splits.
        if let Some(prepare) = self.prepare.take() {
            let first = self.now + self.known.max(self.now);
            let task = move || {
                let (scan, bounds) = prepare()?;
                let count = first.min(bounds.len().saturating_sub(1));
                let splits = scan.execute(Some(bounds[0]..bounds[count]))?;
                VortexResult::Ok((scan, bounds, count, splits))
            };
            let (scan, bounds, count, splits) = self.handle.spawn_cpu(task).await?;
            self.scan = Some(Arc::new(scan));
            self.bounds = bounds;
            self.built = count;
            self.group = count;
            self.waiting.extend(splits);
        }
        loop {
            let left = self.bounds.len().saturating_sub(self.built + 1);
            let free = self.now.saturating_sub(self.running.len());
            // At least one stays known: neighbors often share a block, which is read once if both
            // ask for it by the time it is there.
            let known = self.known.max(self.now);
            let wanted = free + known.div_ceil(2);
            if let Some(scan) = &self.scan
                && left > 0
                && self.waiting.len() < wanted
            {
                let mut count = free + known - self.waiting.len();
                if self.filtered {
                    count = count.max(self.group.saturating_mul(2));
                }
                let count = count.min(left);
                self.group = count;
                let rows = self.bounds[self.built]..self.bounds[self.built + count];
                self.built += count;
                let scan = scan.clone();
                let build = move || scan.execute(Some(rows));
                self.waiting.extend(self.handle.spawn_cpu(build).await?);
                continue;
            }
            for split in self.waiting.drain(..free.min(self.waiting.len())) {
                self.running.push_back(self.handle.spawn(split));
            }
            return Ok(());
        }
    }
}
