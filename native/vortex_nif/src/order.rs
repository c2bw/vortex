//! Sorting, and the first rows of a query in an order.

use hashbrown::HashMap;
use rustler::{Atom, Env, LocalPid, Resource, ResourceArc, Term};
use vortex::array::arrays::{ChunkedArray, PrimitiveArray};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::dtype::DType;
use vortex::mask::Mask;

use futures::StreamExt;

use crate::compact::compact;
use crate::group::{Cells, Column, Slot, fields};
use crate::hooks::Fault;
use crate::local::read_error;
use crate::request::{self, Watch, caught, guarded};
use crate::scan::Plan;
use crate::{Array, atoms};

pub fn row_indices(rows: Vec<u64>) -> ArrayRef {
    PrimitiveArray::new(Buffer::from(rows), Validity::NonNullable).into_array()
}

/// Orders the rows of `array` by the columns of `keys`, each ascending or descending. Equal rows
/// keep their order.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_sort<'a>(
    env: Env<'a>,
    array: ResourceArc<Array>,
    keys: ResourceArc<Array>,
    descending: Vec<bool>,
    left: Option<u64>,
) -> Term<'a> {
    guarded(env, || {
        sort(&array.0, keys.0.clone(), &descending, &Watch::new(left))
            .map(|sorted| ResourceArc::new(Array::new(sorted)))
    })
}

fn sort(
    array: &ArrayRef,
    keys: ArrayRef,
    descending: &[bool],
    watch: &Watch,
) -> Result<ArrayRef, Atom> {
    watch.begin(Fault::SlowSort)?;
    let session = &request::executor()?.session;
    let mut ctx = session.create_execution_ctx();
    if keys.len() != array.len() {
        return Err(atoms::internal());
    }
    let rows = order(keys, descending, array.len(), &mut ctx)?;
    watch.check()?;
    pick_rows(array, rows, &mut ctx)
}

fn pick_rows(array: &ArrayRef, rows: Vec<u64>, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
    array
        .take(row_indices(rows))
        .and_then(|picked| compact(picked, ctx))
        .map_err(read_error)
}

/// A key that orders like the value it stands for, with nulls last in both directions.
type Rank = (bool, u64);

/// The first `count` rows in the order of the key columns. Equal rows keep their order.
fn order(
    keys: ArrayRef,
    descending: &[bool],
    count: usize,
    ctx: &mut ExecutionCtx,
) -> Result<Vec<u64>, Atom> {
    let mut ranks = fields(keys, ctx)?
        .into_iter()
        .zip(descending)
        .map(|(key, down)| Ok(rank(&Column::read(key, ctx)?, *down)))
        .collect::<Result<Vec<_>, Atom>>()?;
    // The keys travel with their rows, so that sorting never jumps through memory. More than
    // two are folded into one from the end.
    while ranks.len() > 2 {
        if let (Some(second), Some(first)) = (ranks.pop(), ranks.pop()) {
            ranks.push(fold(&first, &second));
        }
    }
    Ok(match ranks.as_slice() {
        [only] => first_rows(only.iter().copied(), count),
        [first, second] => first_rows(first.iter().copied().zip(second.iter().copied()), count),
        _ => return Err(atoms::internal()),
    })
}

fn first_rows<K: Ord + Copy>(keys: impl Iterator<Item = K>, count: usize) -> Vec<u64> {
    let mut rows: Vec<(K, u64)> = keys.zip(0..).collect();
    if count < rows.len() {
        if count > 0 {
            rows.select_nth_unstable(count - 1);
        }
        rows.truncate(count);
    }
    rows.sort_unstable();
    rows.into_iter().map(|(_, row)| row).collect()
}

fn rank(column: &Column, descending: bool) -> Vec<Rank> {
    let flip = if descending { u64::MAX } else { 0 };
    let dictionary;
    let cells = match &column.cells {
        Cells::Fixed(cells) => cells,
        Cells::Wide(cells) => {
            dictionary = positions(cells.len(), &column.valid, |row| cells[row].as_slice());
            &dictionary
        }
        Cells::Bytes(cells) => {
            dictionary = positions(column.valid.len(), &column.valid, |row| cells.get(row));
            &dictionary
        }
    };
    let all = column.valid.all_true();
    cells
        .iter()
        .enumerate()
        .map(|(row, cell)| {
            if all || column.valid.value(row) {
                (false, cell ^ flip)
            } else {
                (true, 0)
            }
        })
        .collect()
}

/// Replaces each value by the position of its text among the distinct ones.
fn positions<'a>(rows: usize, valid: &Mask, get: impl Fn(usize) -> &'a [u8]) -> Vec<u64> {
    let mut known: HashMap<&[u8], u32> = HashMap::new();
    let mut distinct: Vec<(u64, &[u8], u32)> = Vec::new();
    let mut numbers = vec![0u64; rows];
    for (row, number) in numbers.iter_mut().enumerate() {
        if valid.value(row) {
            let value = get(row);
            *number = u64::from(*known.entry(value).or_insert_with(|| {
                let id = distinct.len() as u32;
                // Most comparisons end at the first eight bytes.
                let mut prefix = [0; 8];
                let len = value.len().min(8);
                prefix[..len].copy_from_slice(&value[..len]);
                distinct.push((u64::from_be_bytes(prefix), value, id));
                id
            }));
        }
    }
    distinct.sort_unstable();
    let mut position = vec![0u64; distinct.len()];
    for (index, (_, _, id)) in distinct.iter().enumerate() {
        position[*id as usize] = index as u64;
    }
    if !position.is_empty() {
        for number in &mut numbers {
            *number = position[*number as usize];
        }
    }
    numbers
}

/// One key that orders like two.
fn fold(first: &[Rank], second: &[Rank]) -> Vec<Rank> {
    let mut rows: Vec<(Rank, Rank, u64)> = first
        .iter()
        .zip(second)
        .zip(0..)
        .map(|((first, second), row)| (*first, *second, row))
        .collect();
    rows.sort_unstable();
    let mut folded = vec![(false, 0); rows.len()];
    let mut position = 0;
    let mut previous = None;
    for (first, second, row) in rows {
        if previous.is_some_and(|previous| previous != (first, second)) {
            position += 1;
        }
        previous = Some((first, second));
        folded[row as usize] = (false, position);
    }
    folded
}

/// The best rows seen so far. Holds at most `count` rows in order, and fewer than that again (or
/// `max_bytes`) that wait to be sorted into them, so that a large `count` is not sorted anew for
/// every batch.
struct Best {
    count: usize,
    descending: Vec<bool>,
    max_bytes: u64,
    dtype: DType,
    /// Keys and rows, in order.
    held: Option<Part>,
    /// Later parts, each in order.
    waiting: Vec<Part>,
}

struct Part {
    keys: ArrayRef,
    rows: ArrayRef,
}

impl Part {
    fn nbytes(&self) -> u64 {
        self.keys.nbytes() + self.rows.nbytes()
    }
}

impl Best {
    fn new(
        dtype: &DType,
        count: usize,
        descending: Vec<bool>,
        max_bytes: u64,
    ) -> Result<Self, Atom> {
        let dtype = dtype
            .as_struct_fields_opt()
            .and_then(|fields| fields.field_by_index(1))
            .ok_or_else(atoms::internal)?;
        Ok(Self {
            count,
            descending,
            max_bytes,
            dtype,
            held: None,
            waiting: Vec::new(),
        })
    }

    /// Adds a batch that holds a struct of keys and the rows.
    fn update(
        &mut self,
        batch: ArrayRef,
        watch: &Watch,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        if batch.is_empty() {
            return Ok(());
        }
        let parts = fields(batch, ctx)?;
        let [keys, rows] = parts.as_slice() else {
            return Err(atoms::internal());
        };
        let mut first = order(keys.clone(), &self.descending, self.count, ctx)?;
        let mut keys = pick_rows(keys, first.clone(), ctx)?;
        let wanted = self.wanted(&keys, ctx)?;
        if wanted < first.len() {
            first.truncate(wanted);
            keys = keys.slice(0..wanted).map_err(read_error)?;
        }
        if wanted > 0 {
            let rows = pick_rows(rows, first, ctx)?;
            self.add(Part { keys, rows }, watch, ctx)?;
        }
        Ok(())
    }

    /// Adds the best rows of a later part of the data.
    fn merge(&mut self, other: Self, watch: &Watch, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        for part in other.held.into_iter().chain(other.waiting) {
            let wanted = self.wanted(&part.keys, ctx)?;
            if wanted == 0 {
                continue;
            }
            let part = if wanted < part.keys.len() {
                // A copy, because a slice would keep the whole part.
                let first = |array: &ArrayRef, ctx: &mut ExecutionCtx| {
                    array
                        .slice(0..wanted)
                        .and_then(|array| compact(array, ctx))
                        .map_err(read_error)
                };
                Part {
                    keys: first(&part.keys, ctx)?,
                    rows: first(&part.rows, ctx)?,
                }
            } else {
                part
            };
            self.add(part, watch, ctx)?;
        }
        Ok(())
    }

    /// How many rows of a later part, whose keys are in order, can be among the best: those
    /// before the last of `count` rows that are held.
    fn wanted(&self, keys: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<usize, Atom> {
        let Some(held) = self
            .held
            .as_ref()
            .filter(|held| held.keys.len() == self.count)
        else {
            return Ok(keys.len());
        };
        let last = held
            .keys
            .slice(self.count - 1..self.count)
            .map_err(read_error)?;
        // An equal row that is held came first and stays before the new one.
        let joined = join(vec![last, keys.clone()])?;
        let len = joined.len();
        order(joined, &self.descending, len, ctx)?
            .iter()
            .position(|row| *row == 0)
            .ok_or_else(atoms::internal)
    }

    fn add(&mut self, part: Part, watch: &Watch, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        self.waiting.push(part);
        let rows: usize = self.waiting.iter().map(|part| part.keys.len()).sum();
        let bytes: u64 = self.waiting.iter().map(Part::nbytes).sum();
        if self.held.is_none() || rows >= self.count || bytes > self.max_bytes {
            self.settle(watch, ctx)?;
        }
        Ok(())
    }

    /// Sorts the rows that wait into those that are held.
    fn settle(&mut self, watch: &Watch, ctx: &mut ExecutionCtx) -> Result<(), Atom> {
        if !self.waiting.is_empty() {
            watch.check()?;
            let known = self.held.as_ref().map_or(0, |held| held.keys.len()) as u64;
            let mut parts: Vec<Part> = self.held.take().into_iter().collect();
            parts.append(&mut self.waiting);
            if parts.len() > 1 {
                let keys = join(parts.iter().map(|part| part.keys.clone()).collect())?;
                let chosen = order(keys.clone(), &self.descending, self.count, ctx)?;
                watch.check()?;
                if chosen.iter().all(|row| *row < known) {
                    parts.truncate(1);
                } else {
                    let rows = join(parts.into_iter().map(|part| part.rows).collect())?;
                    parts = vec![Part {
                        keys: pick_rows(&keys, chosen.clone(), ctx)?,
                        rows: pick_rows(&rows, chosen, ctx)?,
                    }];
                }
            }
            self.held = parts.pop();
        }
        if self.nbytes() > self.max_bytes {
            return Err(atoms::resource_limit());
        }
        Ok(())
    }

    fn nbytes(&self) -> u64 {
        self.held
            .iter()
            .chain(&self.waiting)
            .map(Part::nbytes)
            .sum()
    }
}

fn join(parts: Vec<ArrayRef>) -> Result<ArrayRef, Atom> {
    let dtype = parts.first().ok_or_else(atoms::internal)?.dtype().clone();
    ChunkedArray::try_new(parts, dtype)
        .map(IntoArray::into_array)
        .map_err(read_error)
}

/// The best rows of one file, until they are merged with those of the others.
struct Leaders(Slot<Best>);

#[rustler::resource_impl]
impl Resource for Leaders {}

/// Finds the first `count` rows of a plan in the order of its keys. The projection holds a
/// struct of keys and the rows.
#[rustler::nif]
fn scan_top(
    env: Env,
    plan: ResourceArc<Plan>,
    count: usize,
    descending: Vec<bool>,
    max_bytes: u64,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let lease = plan.lease()?;
    let mut best = Best::new(plan.dtype(), count, descending, max_bytes)?;
    request::submit_watched(env, owner, timeout, |watch| async move {
        let mut ctx = lease.session().create_execution_ctx();
        let mut stream = plan.stream(&lease, false, None)?;
        while let Some(batch) = stream.next().await {
            watch.begin(Fault::SlowBatch)?;
            best.update(batch.map_err(read_error)?, &watch, &mut ctx)?;
        }
        best.settle(&watch, &mut ctx)?;
        let bytes = best.nbytes();
        Ok(ResourceArc::new(Leaders(Slot::new(best, bytes))))
    })
}

/// Adds the best rows of a later part of the data to `into`. The later part is used up.
#[rustler::nif(schedule = "DirtyCpu")]
fn top_merge(
    into: ResourceArc<Leaders>,
    part: ResourceArc<Leaders>,
    left: Option<u64>,
) -> Result<Atom, Atom> {
    caught(|| {
        let watch = Watch::new(left);
        watch.begin(Fault::SlowMerge)?;
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let later = part.0.take()?;
        into.0
            .update(Best::nbytes, |best| best.merge(later, &watch, &mut ctx))?;
        Ok(atoms::ok())
    })
}

/// Returns the best rows in order, without their keys.
#[rustler::nif(schedule = "DirtyCpu")]
fn top_finish(env: Env<'_>, part: ResourceArc<Leaders>, left: Option<u64>) -> Term<'_> {
    guarded(env, || finish(&part, &Watch::new(left)))
}

fn finish(part: &Leaders, watch: &Watch) -> Result<ResourceArc<Array>, Atom> {
    watch.begin(Fault::SlowFinish)?;
    let mut best = part.0.take()?;
    best.settle(
        watch,
        &mut request::executor()?.session.create_execution_ctx(),
    )?;
    let rows = match best.held {
        None => Canonical::empty(&best.dtype).into_array(),
        Some(held) => held.rows,
    };
    Ok(ResourceArc::new(Array::new(rows)))
}
