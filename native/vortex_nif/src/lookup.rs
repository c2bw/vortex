//! Numbers the groups of text and of several keys.
//!
//! With many groups, most of the time goes to finding the group of each row in a large table. So
//! the table is divided into shards by the hash of the key. Any worker can hash the keys of a
//! batch, each shard can look up its own rows at the same time as the others, and only numbering
//! the new groups, in the order in which they first appear, remains to be done one after another.

use std::sync::Arc;

use hashbrown::HashTable;
use hashbrown::hash_table::Entry;
use rustler::Atom;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
use vortex::array::arrays::VarBinViewArray;
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray, match_each_integer_ptype};
use vortex::buffer::{BitBuffer, Buffer, ByteBuffer};
use vortex::dtype::DType;

use crate::group::{
    ArenaRef, ByteArena, Cells, Column, GROUP_BYTES, distinct_bytes_hasher, hash_bytes,
};
use crate::request::Watch;
use crate::{atoms, parallel};

pub const SHARDS: usize = 16;

fn shard(hash: u64) -> usize {
    // The table uses the lowest and the highest bits.
    (hash >> 32) as usize % SHARDS
}

/// Recent keys that a row is compared with. A row of a key from before those counts as new.
const RECENT: usize = 4096;

/// The rows of a batch, numbered by key, without most of the repeated ones. Rows with the same
/// number have equal keys, but a key may have several numbers.
pub struct Repeats {
    pub numbers: Vec<u32>,
    /// The first row of each number.
    pub firsts: Vec<u32>,
    /// The hash of each number, 0 for a null in `text`.
    hashes: Vec<u64>,
}

impl Repeats {
    /// Numbers the rows from `start`, which are at most `u32::MAX`.
    pub fn new(columns: &[Column], text: bool, start: usize, rows: usize) -> Result<Self, Atom> {
        u32::try_from(rows).map_err(|_| atoms::resource_limit())?;
        let hasher = distinct_bytes_hasher();
        let changed = changes(columns, start, rows);
        let mut found = Self {
            numbers: Vec::with_capacity(rows),
            firsts: Vec::new(),
            hashes: Vec::new(),
        };
        let mut recent = vec![u32::MAX; RECENT];
        let mut key = Vec::new();
        let mut last = 0;
        for (row, &changed) in changed.iter().enumerate() {
            if changed {
                let at = start + row;
                let hash = if !text {
                    encode(columns, at, &mut key);
                    hash_bytes(hasher, &key)
                } else if columns[0].valid.value(at) {
                    hash_bytes(hasher, columns[0].cells.bytes_at(at))
                } else {
                    0
                };
                let slot = &mut recent[(hash >> 40) as usize % RECENT];
                let known = found.hashes.get(*slot as usize) == Some(&hash)
                    && same(columns, start + found.firsts[*slot as usize] as usize, at);
                if !known {
                    *slot = found.firsts.len() as u32;
                    found.firsts.push(row as u32);
                    found.hashes.push(hash);
                }
                last = *slot;
            }
            found.numbers.push(last);
        }
        Ok(found)
    }
}

/// Whether each row may have another key than the one before. The first one always has.
pub fn changes(columns: &[Column], start: usize, rows: usize) -> Vec<bool> {
    fn compare<T: PartialEq>(values: &[T], changed: &mut [bool]) {
        for (changed, pair) in changed[1..].iter_mut().zip(values.windows(2)) {
            *changed |= pair[0] != pair[1];
        }
    }
    let mut changed = vec![false; rows];
    let Some(first) = changed.first_mut() else {
        return changed;
    };
    *first = true;
    for column in columns {
        match &column.cells {
            Cells::Primitive(values) if values.ptype().is_int() => {
                match_each_integer_ptype!(values.ptype(), |T| {
                    compare(&values.as_slice::<T>()[start..start + rows], &mut changed);
                });
            }
            Cells::Bytes(strings) => {
                // Mostly, equal text has equal views, and different text never has.
                for (changed, pair) in changed[1..]
                    .iter_mut()
                    .zip(strings.views()[start..start + rows].windows(2))
                {
                    *changed |= pair[0].as_u128() != pair[1].as_u128();
                }
            }
            cells => {
                for (row, changed) in changed.iter_mut().enumerate().skip(1) {
                    *changed = *changed || !same_cells(cells, start + row - 1, start + row);
                }
            }
        }
        if !column.valid.all_true() {
            let mut before = false;
            for (row, changed) in changed.iter_mut().enumerate() {
                let valid = column.valid.value(start + row);
                *changed |= valid != before;
                before = valid;
            }
        }
    }
    changed
}

fn same_cells(cells: &Cells, a: usize, b: usize) -> bool {
    match cells {
        Cells::Bool(_) | Cells::Primitive(_) => cells.fixed_at(a) == cells.fixed_at(b),
        Cells::Decimal(_) => cells.wide_at(a) == cells.wide_at(b),
        Cells::Uuid(_) => cells.uuid_at(a) == cells.uuid_at(b),
        Cells::Bytes(strings) => strings.get(a) == strings.get(b),
    }
}

fn same(columns: &[Column], a: usize, b: usize) -> bool {
    columns.iter().all(|column| {
        let valid = column.valid.value(a);
        valid == column.valid.value(b) && (!valid || same_cells(&column.cells, a, b))
    })
}

/// The keys of some rows with their hashes, ordered by shard.
pub struct Hashed {
    columns: Arc<Vec<Column>>,
    /// Whether the key is one column of text or bytes.
    text: bool,
    /// The row of `columns` that is the first here.
    start: usize,
    repeats: Repeats,
    /// The numbers of `repeats` in each shard after those of the one before.
    keys: Vec<u32>,
    ends: [usize; SHARDS],
    /// The numbers without a key, for `text`. Several keys have nulls as a part of the key.
    nulls: Vec<u32>,
}

impl Hashed {
    /// Hashes the keys of the rows from `start`, which are at most `u32::MAX`.
    pub fn new(
        columns: Arc<Vec<Column>>,
        text: bool,
        start: usize,
        rows: usize,
    ) -> Result<Self, Atom> {
        if text
            && !matches!(columns.as_slice(), [column] if matches!(column.cells, Cells::Bytes(_)))
        {
            return Err(atoms::internal());
        }
        let repeats = Repeats::new(&columns, text, start, rows)?;
        let null = |number: usize| {
            text && !columns[0]
                .valid
                .value(start + repeats.firsts[number] as usize)
        };
        let mut nulls = Vec::new();
        let mut counts = [0usize; SHARDS];
        for (number, &hash) in repeats.hashes.iter().enumerate() {
            if null(number) {
                nulls.push(number as u32);
            } else {
                counts[shard(hash)] += 1;
            }
        }
        let mut next = [0usize; SHARDS];
        let mut end = 0;
        for (next, count) in next.iter_mut().zip(counts) {
            *next = end;
            end += count;
        }
        let mut keys = vec![0u32; end];
        let mut skip = nulls.iter().copied().peekable();
        for (number, &hash) in repeats.hashes.iter().enumerate() {
            if skip.next_if_eq(&(number as u32)).is_none() {
                let next = &mut next[shard(hash)];
                keys[*next] = number as u32;
                *next += 1;
            }
        }
        Ok(Self {
            columns,
            text,
            start,
            repeats,
            keys,
            ends: next,
            nulls,
        })
    }

    /// The key of a number, which may be written to `buffer`.
    #[inline]
    fn key<'a>(&'a self, number: u32, buffer: &'a mut Vec<u8>) -> &'a [u8] {
        let row = self.start + self.repeats.firsts[number as usize] as usize;
        if self.text {
            return self.columns[0].cells.bytes_at(row);
        }
        encode(&self.columns, row, buffer);
        buffer
    }

    fn keys(&self, shard: usize) -> &[u32] {
        let start = if shard == 0 { 0 } else { self.ends[shard - 1] };
        &self.keys[start..self.ends[shard]]
    }
}

/// Writes the keys of a row such that different ones never have the same bytes. Text is copied
/// again for each use, as that takes less memory than keeping it for all rows of a batch.
pub fn encode(columns: &[Column], row: usize, key: &mut Vec<u8>) {
    key.clear();
    for column in columns {
        if !column.valid.value(row) {
            key.push(0);
            continue;
        }
        key.push(1);
        match &column.cells {
            Cells::Bool(_) | Cells::Primitive(_) => {
                key.extend_from_slice(&column.cells.fixed_at(row).to_le_bytes());
            }
            Cells::Decimal(_) => key.extend_from_slice(&column.cells.wide_at(row)),
            Cells::Uuid(_) => key.extend_from_slice(column.cells.uuid_at(row)),
            Cells::Bytes(cells) => {
                let bytes = cells.get(row);
                key.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                key.extend_from_slice(bytes);
            }
        }
    }
}

/// Estimated bytes of a new key, which may be both here and in a result.
fn held(key: &[u8]) -> u64 {
    (GROUP_BYTES + 2 * key.len()) as u64
}

struct Known {
    hash: u64,
    at: ArenaRef,
    /// The number of the key in its shard.
    local: u32,
}

/// The keys with some hashes.
struct Shard {
    table: HashTable<Known>,
    arena: ByteArena,
    /// The keys by their number in this shard, for `text`. Several keys have columns of their own.
    keys: Vec<BinaryView>,
    text: bool,
    /// The number of the next key.
    local: u32,
}

/// What a shard found for its keys of a batch.
struct Found {
    /// The number in the shard of each key.
    locals: Vec<u32>,
    /// The numbers in the batch of the new keys.
    firsts: Vec<u32>,
    held: u64,
}

impl Shard {
    fn number(&mut self, hash: u64, key: &[u8]) -> Result<(u32, bool), Atom> {
        let arena = &self.arena;
        let entry = self.table.entry(
            hash,
            |known| known.hash == hash && arena.get(known.at) == key,
            |known| known.hash,
        );
        match entry {
            Entry::Occupied(entry) => Ok((entry.get().local, false)),
            Entry::Vacant(entry) => {
                let at = self.arena.push(key)?;
                let local = self.local;
                self.local += 1;
                if self.text {
                    self.keys
                        .push(BinaryView::make_view(key, at.slab, at.offset));
                }
                entry.insert(Known { hash, at, local });
                Ok((local, true))
            }
        }
    }

    fn look_up(&mut self, shard: usize, batch: &Hashed) -> Result<Found, Atom> {
        let keys = batch.keys(shard);
        let mut found = Found {
            locals: Vec::with_capacity(keys.len()),
            firsts: Vec::new(),
            held: 0,
        };
        let mut buffer = Vec::new();
        for &number in keys {
            let key = batch.key(number, &mut buffer);
            let hash = batch.repeats.hashes[number as usize];
            let (local, new) = self.number(hash, key)?;
            if new {
                found.firsts.push(number);
                found.held += held(key);
            }
            found.locals.push(local);
        }
        Ok(found)
    }
}

/// What a shard found for the keys of the same shard of another index.
struct Merged {
    /// The number here of each key there, and whether it is new.
    locals: Vec<(u32, bool)>,
    held: u64,
}

impl Shard {
    /// Adds the keys of a later part in their order there.
    fn merge(&mut self, other: &Self, watch: &Watch) -> Result<Merged, Atom> {
        let mut keys = vec![None; other.table.len()];
        for known in &other.table {
            keys[known.local as usize] = Some((known.hash, known.at));
        }
        let mut merged = Merged {
            locals: Vec::with_capacity(keys.len()),
            held: 0,
        };
        for (number, key) in keys.into_iter().enumerate() {
            if number % 4096 == 0 {
                watch.check()?;
            }
            let (hash, at) = key.ok_or_else(atoms::internal)?;
            let key = other.arena.get(at);
            let found = self.number(hash, key)?;
            if found.1 {
                merged.held += held(key);
            }
            merged.locals.push(found);
        }
        Ok(merged)
    }
}

/// Where the key of a group is. The null group has the shard `SHARDS`.
struct KeyAt {
    shard: u32,
    local: u32,
}

/// Finds the groups of text and of several keys.
pub struct BytesIndex {
    /// Whether the key is one column of text or bytes.
    pub text: bool,
    shards: Vec<Shard>,
    /// The groups of the keys of each shard.
    groups: Vec<Vec<u32>>,
    null: Option<u32>,
    /// The keys in the order of the groups.
    order: Vec<KeyAt>,
}

impl BytesIndex {
    pub fn new(text: bool) -> Self {
        Self {
            text,
            shards: (0..SHARDS)
                .map(|_| Shard {
                    table: HashTable::new(),
                    arena: ByteArena::default(),
                    keys: Vec::new(),
                    text,
                    local: 0,
                })
                .collect(),
            groups: vec![Vec::new(); SHARDS],
            null: None,
            order: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    /// The keys of `text` as a column, which takes over their bytes.
    pub fn into_column(self, dtype: DType) -> ArrayRef {
        let mut buffers: Vec<ByteBuffer> = Vec::new();
        let mut firsts = Vec::with_capacity(SHARDS);
        let mut keys = Vec::with_capacity(SHARDS);
        for shard in self.shards {
            firsts.push(buffers.len() as u32);
            buffers.extend(shard.arena.into_slabs().into_iter().map(ByteBuffer::from));
            keys.push(shard.keys);
        }
        let views: Buffer<BinaryView> = self
            .order
            .iter()
            .map(|at| {
                let Some(keys) = keys.get(at.shard as usize) else {
                    return BinaryView::empty_view();
                };
                let mut view = keys[at.local as usize];
                if !view.is_inlined() {
                    view.as_view_mut().buffer_index += firsts[at.shard as usize];
                }
                view
            })
            .collect();
        let validity = match self.null {
            Some(null) => {
                let null = null as usize;
                Validity::from(BitBuffer::collect_bool(views.len(), |row| row != null))
            }
            None => dtype.nullability().into(),
        };
        // SAFETY: The views are in the bounds of the slabs that they were made for, and the keys
        // are values of a column of the same type, so that text is valid.
        unsafe { VarBinViewArray::new_unchecked(views, buffers.into(), dtype, validity) }
            .into_array()
    }

    /// The group of one key, which may be new.
    pub fn group(&mut self, key: Option<&[u8]>, bytes: &mut u64) -> Result<u32, Atom> {
        let Some(key) = key else {
            return Ok(self.null_group());
        };
        let hash = hash_bytes(distinct_bytes_hasher(), key);
        let shard = shard(hash);
        let (local, new) = self.shards[shard].number(hash, key)?;
        if new {
            *bytes += held(key);
            self.add(shard);
        }
        Ok(self.groups[shard][local as usize])
    }

    /// Adds the groups of a later part. Returns the group here of each one there.
    pub fn merge_groups(
        &mut self,
        other: &Self,
        watch: &Watch,
        bytes: &mut u64,
    ) -> Result<Vec<u32>, Atom> {
        // Both have the same hashes, so each shard only gets keys from the same one.
        let shards = self.shards.iter_mut().zip(&other.shards).collect();
        let found = parallel::each(
            parallel::threads(other.len()),
            shards,
            |(shard, other): (&mut Shard, &Shard)| shard.merge(other, watch),
        )?;
        *bytes += found.iter().map(|found| found.held).sum::<u64>();
        // New keys got their numbers in the order of the groups there, as `add` gives them.
        let groups = other.order.iter().map(|at| {
            let shard = at.shard as usize;
            let Some(found) = found.get(shard) else {
                return self.null_group();
            };
            let (local, new) = found.locals[at.local as usize];
            if new {
                self.add(shard);
            }
            self.groups[shard][local as usize]
        });
        Ok(groups.collect())
    }

    fn null_group(&mut self) -> u32 {
        *self.null.get_or_insert_with(|| {
            self.order.push(KeyAt {
                shard: SHARDS as u32,
                local: 0,
            });
            self.order.len() as u32 - 1
        })
    }

    /// Makes a group for the next key of a shard.
    fn add(&mut self, shard: usize) {
        self.order.push(KeyAt {
            shard: shard as u32,
            local: self.groups[shard].len() as u32,
        });
        self.groups[shard].push(self.order.len() as u32 - 1);
    }

    /// Adds the groups of some rows to `numbers`, and the first rows of new groups to `firsts`.
    pub fn number(
        &mut self,
        batch: &Hashed,
        numbers: &mut Vec<u32>,
        firsts: &mut Vec<u64>,
        held: &mut u64,
    ) -> Result<(), Atom> {
        let found = self.shards.iter_mut().enumerate();
        let found = found
            .map(|(shard, keys)| keys.look_up(shard, batch))
            .collect::<Result<Vec<_>, _>>()?;
        self.merge(batch, &found, numbers, firsts, held);
        Ok(())
    }

    fn merge(
        &mut self,
        batch: &Hashed,
        found: &[Found],
        numbers: &mut Vec<u32>,
        firsts: &mut Vec<u64>,
        held: &mut u64,
    ) {
        // Numbers in the batch are in the order of their first rows, and so are the new groups.
        const KNOWN: u8 = u8::MAX;
        let repeats = &batch.repeats;
        let mut new = vec![KNOWN; repeats.firsts.len()];
        for (shard, found) in found.iter().enumerate() {
            for &number in &found.firsts {
                new[number as usize] = shard as u8;
            }
            *held += found.held;
        }
        if self.null.is_none()
            && let Some(&number) = batch.nulls.first()
        {
            new[number as usize] = SHARDS as u8;
        }
        for (&shard, &row) in new.iter().zip(&repeats.firsts) {
            if shard == KNOWN {
                continue;
            }
            firsts.push(numbers.len() as u64 + u64::from(row));
            if usize::from(shard) == SHARDS {
                self.null_group();
            } else {
                self.add(shard.into());
            }
        }
        let mut all = vec![0; repeats.firsts.len()];
        for (shard, found) in found.iter().enumerate() {
            let groups = &self.groups[shard];
            for (&number, &local) in batch.keys(shard).iter().zip(&found.locals) {
                all[number as usize] = groups[local as usize];
            }
        }
        if let Some(null) = self.null {
            for &number in &batch.nulls {
                all[number as usize] = null;
            }
        }
        numbers.extend(repeats.numbers.iter().map(|&number| all[number as usize]));
    }
}

/// Tasks that each own a shard of an index and look up its rows of one batch after another.
pub struct Lookups(Vec<Lookup>);

struct Lookup {
    batches: UnboundedSender<Arc<Hashed>>,
    found: UnboundedReceiver<Result<Found, Atom>>,
    task: JoinHandle<Shard>,
}

impl Lookups {
    /// Takes the shards out of `index`, which `finish` puts back.
    pub fn start(index: &mut BytesIndex) -> Self {
        let shards = std::mem::take(&mut index.shards).into_iter().enumerate();
        Self(
            shards
                .map(|(number, mut shard)| {
                    let (batches, mut next) = unbounded_channel::<Arc<Hashed>>();
                    let (send, found) = unbounded_channel();
                    let task = tokio::spawn(async move {
                        while let Some(batch) = next.recv().await {
                            // Nobody waits for this any more after an error or a cancellation.
                            if send.send(shard.look_up(number, &batch)).is_err() {
                                break;
                            }
                        }
                        shard
                    });
                    Lookup {
                        batches,
                        found,
                        task,
                    }
                })
                .collect(),
        )
    }

    /// Looks up the keys of a batch after those sent before. The caller bounds how many wait.
    pub fn send(&self, batch: &Arc<Hashed>) -> Result<(), Atom> {
        self.0.iter().try_for_each(|lookup| {
            let sent = lookup.batches.send(batch.clone());
            sent.map_err(|_| atoms::internal())
        })
    }

    /// Waits for the first batch that was sent and not received yet, and numbers its groups.
    pub async fn receive(
        &mut self,
        index: &mut BytesIndex,
        batch: &Hashed,
        numbers: &mut Vec<u32>,
        firsts: &mut Vec<u64>,
        held: &mut u64,
    ) -> Result<(), Atom> {
        let mut found = Vec::with_capacity(self.0.len());
        for lookup in &mut self.0 {
            found.push(lookup.found.recv().await.ok_or_else(atoms::internal)??);
        }
        index.merge(batch, &found, numbers, firsts, held);
        Ok(())
    }

    pub async fn finish(self, index: &mut BytesIndex) -> Result<(), Atom> {
        for Lookup { batches, task, .. } in self.0 {
            drop(batches);
            index
                .shards
                .push(task.await.map_err(|_| atoms::internal())?);
        }
        Ok(())
    }
}
