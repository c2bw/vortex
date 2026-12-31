//! Scans that start their row splits as the consumer needs them.
//!
//! Upstream registers the reads of all splits before the first batch, and decodes a fixed number
//! of them at once. That is right for a consumer that takes everything. One that may stop early,
//! at a limit or after a batch, pays for what it never uses. Here the first splits start alone,
//! and each one that is done lets more start.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::FuturesOrdered;
use futures::{FutureExt, StreamExt};
use vortex::array::ArrayRef;
use vortex::error::VortexResult;
use vortex::expr::BoundExpression;
use vortex::io::runtime::{Handle, Task};
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::scan::repeated_scan::RepeatedScan;
use vortex::layout::scan::scan_builder::{ScanBuilder, referenced_field_masks};
use vortex::layout::scan::split_by::SplitBy;

use crate::shared_reads::{Lease, Readers};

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

type Split<T> = BoxFuture<'static, VortexResult<Option<T>>>;

/// What is read.
struct Query<T> {
    readers: Arc<Readers>,
    filter: Option<BoundExpression>,
    projection: BoundExpression,
    range: Range<u64>,
    map: Map<T>,
}

impl<T: Send + 'static> Query<T> {
    fn scan(&self, lease: &Lease, bounds: Arc<[u64]>) -> VortexResult<RepeatedScan<T>> {
        let map = self.map.clone();
        let session = self.readers.file().session().clone();
        ScanBuilder::new(session, lease.reader().clone())
            .with_projection(self.projection.clone())
            .with_some_filter(self.filter.clone())
            .with_row_range(self.range.clone())
            .with_natural_splits(bounds)
            .map(move |rows| map(rows))
            .prepare()
    }

    /// Reads one split with readers of its own.
    async fn alone(&self, rows: Range<u64>) -> VortexResult<Option<T>> {
        let split = {
            let lease = Readers::alone(self.readers.file().clone()).get()?;
            let bounds = [rows.start, rows.end];
            let mut splits = self.scan(&lease, bounds.into())?.execute(Some(rows))?;
            splits.pop()
        };
        match split {
            Some(split) => split.await,
            None => Ok(None),
        }
    }
}

/// Which splits are read, and by which readers.
struct Plan<T> {
    query: Arc<Query<T>>,
    /// Where splits start and end.
    bounds: Arc<[u64]>,
    lease: Option<Lease>,
    scan: Option<RepeatedScan<T>>,
}

impl<T: Send + 'static> Plan<T> {
    /// Finds the splits. This and `build` walk the layout, which can take long in a wide file.
    fn split(&mut self) -> VortexResult<()> {
        let query = &self.query;
        let fields = referenced_field_masks(&query.projection, query.filter.as_ref())?;
        let lease = query.readers.get()?;
        self.bounds = SplitBy::default()
            .splits(lease.reader().as_ref(), &query.range, &fields)?
            .into();
        self.lease = Some(lease);
        Ok(())
    }

    fn build(&mut self, splits: Range<usize>) -> VortexResult<Vec<Split<T>>> {
        let rows = self.bounds[splits.start]..self.bounds[splits.end];
        let old = self.lease.take();
        let lease = self.query.readers.renew(old.clone())?;
        // The old readers keep the dictionaries of all blocks so far.
        let scan = match self.scan.take() {
            Some(scan) if old.is_some_and(|old| old.is(&lease)) => scan,
            _ => self.query.scan(&lease, self.bounds.clone())?,
        };
        let tasks = scan.execute(Some(rows))?;
        self.scan = Some(scan);
        self.lease = Some(lease.clone());
        let bounds = self.bounds[splits.start..=splits.end].windows(2);
        let bounds = bounds.map(|bounds| bounds[0]..bounds[1]);
        // There are no tasks at all if the filter rules out the file.
        let splits = tasks.into_iter().zip(bounds).map(|(split, rows)| {
            let watch = lease.watch();
            let query = self.query.clone();
            async move {
                match split.await {
                    Err(_) if watch.may_fail_for_others() => query.alone(rows).await,
                    result => result,
                }
            }
            .boxed()
        });
        Ok(splits.collect())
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
    waiting: VecDeque<Split<T>>,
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
        let empty = range.is_empty();
        let query = Query {
            readers: readers.clone(),
            filter: filter.cloned(),
            projection,
            map: Arc::new(map),
            range,
        };
        let plan = Plan {
            query: Arc::new(query),
            bounds: Arc::default(),
            lease: None,
            scan: None,
        };
        Self {
            handle: readers.file().session().handle(),
            plan: (!empty).then(|| Box::new(plan)),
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
            if self.waiting.len() < free.saturating_add(known.div_ceil(2))
                && let Some(mut plan) = self.plan.take()
            {
                let mut wanted = free.saturating_add(known) - self.waiting.len();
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
