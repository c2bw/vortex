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
use vortex::io::runtime::{Handle, Task};
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::LayoutReaderRef;
use vortex::layout::scan::repeated_scan::{RepeatedScan, ScanTasks};
use vortex::layout::scan::scan_builder::{ScanBuilder, referenced_field_masks};
use vortex::layout::scan::split_by::SplitBy;

use crate::shared_reads::Readers;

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

type Map<T> = Arc<dyn Fn(ArrayRef) -> VortexResult<T> + Send + Sync>;

/// What is read, and by which readers.
struct Plan<T> {
    readers: Arc<Readers>,
    filter: Option<BoundExpression>,
    projection: BoundExpression,
    range: Range<u64>,
    map: Map<T>,
    /// Where splits start and end.
    bounds: Arc<[u64]>,
    scan: Option<(LayoutReaderRef, RepeatedScan<T>)>,
}

impl<T: Send + 'static> Plan<T> {
    /// Finds the splits. This and `build` walk the layout, which can take long in a wide file.
    fn split(&mut self) -> VortexResult<()> {
        let fields = referenced_field_masks(&self.projection, self.filter.as_ref())?;
        let reader = self.readers.get()?;
        self.bounds = SplitBy::default()
            .splits(reader.as_ref(), &self.range, &fields)?
            .into();
        Ok(())
    }

    fn build(&mut self, splits: Range<usize>) -> VortexResult<ScanTasks<T>> {
        let rows = self.bounds[splits.start]..self.bounds[splits.end];
        let reader = self.readers.get()?;
        // The old readers keep the dictionaries of all blocks so far.
        if !matches!(&self.scan, Some((old, _)) if Arc::ptr_eq(old, &reader)) {
            self.scan = None;
            let map = self.map.clone();
            let session = self.readers.file().session().clone();
            let scan = ScanBuilder::new(session, reader.clone())
                .with_projection(self.projection.clone())
                .with_some_filter(self.filter.clone())
                .with_row_range(self.range.clone())
                .with_natural_splits(self.bounds.clone())
                .map(move |rows| map(rows))
                .prepare()?;
            self.scan = Some((reader, scan));
        }
        match &self.scan {
            Some((_, scan)) => scan.execute(Some(rows)),
            None => Ok(Vec::new()),
        }
    }
}

/// The splits of one scan, in order.
pub struct Splits<T: Send + 'static> {
    handle: Handle,
    /// `None` when all splits are built.
    plan: Option<Box<Plan<T>>>,
    /// How many splits there are, once that is known, and how many have been built.
    count: Option<usize>,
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
    /// Scans the rows of `range`, if there are any. `map` runs on the workers.
    pub fn new(
        readers: &Arc<Readers>,
        filter: Option<&BoundExpression>,
        projection: BoundExpression,
        range: Range<u64>,
        ahead: Ahead,
        map: impl Fn(ArrayRef) -> VortexResult<T> + Send + Sync + 'static,
    ) -> Self {
        let plan = Plan {
            readers: readers.clone(),
            filter: filter.cloned(),
            projection,
            map: Arc::new(map),
            bounds: Arc::default(),
            scan: None,
            range: range.clone(),
        };
        Self {
            handle: readers.file().session().handle(),
            plan: (!range.is_empty()).then(|| Box::new(plan)),
            count: None,
            built: 0,
            filtered: filter.is_some(),
            group: 0,
            waiting: VecDeque::new(),
            running: FuturesOrdered::new(),
            now: ahead.first.clamp(1, ahead.most.max(1)),
            most: ahead.most.max(1),
            known: ahead.known.max(1),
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
        self.plan = None;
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
        loop {
            let free = self.now.saturating_sub(self.running.len());
            // At least one stays known: neighbors often share a block, which is read once if both
            // ask for it by the time it is there.
            let known = self.known.max(self.now);
            if self.waiting.len() < free + known.div_ceil(2)
                && let Some(mut plan) = self.plan.take()
            {
                let mut wanted = free + known - self.waiting.len();
                if self.filtered {
                    wanted = wanted.max(self.group.saturating_mul(2));
                }
                let (count, built) = (self.count, self.built);
                let task = move || {
                    if count.is_none() {
                        plan.split()?;
                    }
                    let count = plan.bounds.len().saturating_sub(1);
                    let end = built.saturating_add(wanted).min(count);
                    let splits = plan.build(built..end)?;
                    VortexResult::Ok((plan, count, end, splits))
                };
                let (plan, count, end, splits) = self.handle.spawn_cpu(task).await?;
                self.count = Some(count);
                self.group = end - self.built;
                self.built = end;
                self.waiting.extend(splits);
                self.plan = (end < count).then_some(plan);
                continue;
            }
            for split in self.waiting.drain(..free.min(self.waiting.len())) {
                self.running.push_back(self.handle.spawn(split));
            }
            return Ok(());
        }
    }
}
