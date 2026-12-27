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
use vortex::array::{ArrayRef, IntoArray};
use vortex::buffer::{BitBuffer, Buffer, ByteBuffer};
use vortex::dtype::DType;

use crate::atoms;
use crate::group::{
    ArenaRef, ByteArena, Cells, Column, GROUP_BYTES, distinct_bytes_hasher, hash_bytes,
};

pub const SHARDS: usize = 16;

fn shard(hash: u64) -> usize {
    // The table uses the lowest and the highest bits.
    (hash >> 32) as usize % SHARDS
}

/// The keys of some rows with their hashes, ordered by shard.
pub struct Hashed {
    columns: Arc<Vec<Column>>,
    /// Whether the key is one column of text or bytes.
    text: bool,
    /// The row of `columns` that is the first here.
    start: usize,
    hashes: Vec<u64>,
    /// The rows of each shard after those of the one before.
    rows: Vec<u32>,
    ends: [usize; SHARDS],
    /// The rows without a key, for `text`. Several keys have nulls as a part of the key.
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
        u32::try_from(rows).map_err(|_| atoms::resource_limit())?;
        let hasher = distinct_bytes_hasher();
        let mut hashes = Vec::with_capacity(rows);
        let mut nulls = Vec::new();
        if text {
            let [
                Column {
                    cells: Cells::Bytes(strings),
                    valid,
                },
            ] = columns.as_slice()
            else {
                return Err(atoms::internal());
            };
            let all = valid.all_true();
            for row in 0..rows {
                if all || valid.value(start + row) {
                    hashes.push(hash_bytes(hasher, strings.get(start + row)));
                } else {
                    hashes.push(0);
                    nulls.push(row as u32);
                }
            }
        } else {
            let mut key = Vec::new();
            for row in start..start + rows {
                encode(&columns, row, &mut key);
                hashes.push(hash_bytes(hasher, &key));
            }
        }

        let mut counts = [0usize; SHARDS];
        for &hash in &hashes {
            counts[shard(hash)] += 1;
        }
        // The hash of a null is that of no key, and belongs to the first shard.
        counts[0] -= nulls.len();
        let mut next = [0usize; SHARDS];
        let mut end = 0;
        for (next, count) in next.iter_mut().zip(counts) {
            *next = end;
            end += count;
        }
        let mut ordered = vec![0u32; end];
        let mut skip = nulls.iter().copied().peekable();
        for (row, &hash) in hashes.iter().enumerate() {
            if skip.next_if_eq(&(row as u32)).is_none() {
                let next = &mut next[shard(hash)];
                ordered[*next] = row as u32;
                *next += 1;
            }
        }
        Ok(Self {
            columns,
            text,
            start,
            hashes,
            rows: ordered,
            ends: next,
            nulls,
        })
    }

    /// The key of a row, which may be written to `buffer`.
    #[inline]
    fn key<'a>(&'a self, row: u32, buffer: &'a mut Vec<u8>) -> &'a [u8] {
        let row = self.start + row as usize;
        if self.text {
            return self.columns[0].cells.bytes_at(row);
        }
        encode(&self.columns, row, buffer);
        buffer
    }

    fn rows(&self, shard: usize) -> &[u32] {
        let start = if shard == 0 { 0 } else { self.ends[shard - 1] };
        &self.rows[start..self.ends[shard]]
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

/// What a shard found for its rows of a batch.
struct Found {
    /// The number in the shard of each row.
    locals: Vec<u32>,
    /// The first rows of the new keys.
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
        let rows = batch.rows(shard);
        let mut found = Found {
            locals: Vec::with_capacity(rows.len()),
            firsts: Vec::new(),
            held: 0,
        };
        let mut buffer = Vec::new();
        for &row in rows {
            let key = batch.key(row, &mut buffer);
            let (local, new) = self.number(batch.hashes[row as usize], key)?;
            if new {
                found.firsts.push(row);
                found.held += held(key);
            }
            found.locals.push(local);
        }
        Ok(found)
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

    /// The keys of `text` in the order of the groups, `None` for null.
    pub fn keys(&self) -> impl Iterator<Item = Option<&[u8]>> {
        self.order.iter().map(|at| {
            let shard = self.shards.get(at.shard as usize)?;
            Some(shard.arena.view(&shard.keys[at.local as usize]))
        })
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
        let mut new: Vec<(u32, usize)> = Vec::new();
        for (shard, found) in found.iter().enumerate() {
            new.extend(found.firsts.iter().map(|&row| (row, shard)));
            *held += found.held;
        }
        if self.null.is_none() {
            new.extend(batch.nulls.first().map(|&row| (row, SHARDS)));
        }
        new.sort_unstable();
        let base = numbers.len();
        for (row, shard) in new {
            firsts.push(base as u64 + u64::from(row));
            if shard == SHARDS {
                self.null_group();
            } else {
                self.add(shard);
            }
        }
        numbers.resize(base + batch.hashes.len(), 0);
        let numbers = &mut numbers[base..];
        for (shard, found) in found.iter().enumerate() {
            let groups = &self.groups[shard];
            for (&row, &local) in batch.rows(shard).iter().zip(&found.locals) {
                numbers[row as usize] = groups[local as usize];
            }
        }
        if let Some(null) = self.null {
            for &row in &batch.nulls {
                numbers[row as usize] = null;
            }
        }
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
