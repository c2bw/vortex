//! Bounds how deep lazy operations nest.
//!
//! Slices, filters and concatenations are lazy upstream: each wraps the array that it is given.
//! Decoding one, and even dropping it, recurses once or more per level, and no error can stop
//! that before it overflows the stack of the thread, which ends the VM.

use std::ops::Range;

use rustler::Atom;
use vortex::array::arrays::chunked::ChunkedArraySlotsExt;
use vortex::array::arrays::slice::SliceArraySlotsExt;
use vortex::array::arrays::{Chunked, Slice};
use vortex::array::{ArrayRef, IntoArray, RecursiveCanonical, VortexSessionExecute};
use vortex::error::VortexResult;

use crate::{atoms, local::read_error, request};

/// The verifier of the metadata of files stops at this depth too. Decoding this many levels takes
/// a fraction of the stack of a scheduler or worker.
const MAX_DEPTH: usize = 64;

/// Slices `array`, of which a slice is replaced by one of what it wraps.
pub fn slice(array: &ArrayRef, mut range: Range<usize>) -> VortexResult<ArrayRef> {
    let mut inner = array.clone();
    while range.end <= inner.len() && range.start <= range.end {
        let Some((child, start)) = inner
            .as_opt::<Slice>()
            .map(|outer| (outer.child().clone(), outer.slice_range().start))
        else {
            break;
        };
        range = range.start + start..range.end + start;
        inner = child;
    }
    inner.slice(range)
}

/// Replaces chunked arrays among `chunks` by their own chunks.
pub fn flatten(chunks: Vec<ArrayRef>) -> Vec<ArrayRef> {
    if !chunks.iter().any(|chunk| chunk.is::<Chunked>()) {
        return chunks;
    }
    let mut flat = Vec::with_capacity(chunks.len());
    let mut pending: Vec<ArrayRef> = chunks.into_iter().rev().collect();
    while let Some(chunk) = pending.pop() {
        match chunk.as_opt::<Chunked>() {
            Some(chunked) => {
                let chunks: Vec<_> = ChunkedArraySlotsExt::chunks(chunked)
                    .iter()
                    .cloned()
                    .collect();
                pending.extend(chunks.into_iter().rev());
            }
            None => flat.push(chunk),
        }
    }
    flat
}

/// Whether `array` has more than `limit` levels. Does not recurse.
fn deeper_than(array: &ArrayRef, limit: usize) -> bool {
    let mut pending = vec![(array.clone(), 1)];
    while let Some((node, depth)) = pending.pop() {
        if depth > limit {
            return true;
        }
        pending.extend(node.children().into_iter().map(|child| (child, depth + 1)));
    }
    false
}

/// The result of an operation on an array, decoded if it nests too deep for others to follow.
/// The operand must have passed through here too, so that `array` is only a few levels over.
pub fn bounded(array: ArrayRef) -> Result<ArrayRef, Atom> {
    if !deeper_than(&array, MAX_DEPTH) {
        return Ok(array);
    }
    if deeper_than(&array, 2 * MAX_DEPTH) {
        return Err(atoms::resource_limit());
    }
    let mut ctx = request::executor()?.session.create_execution_ctx();
    let decoded = array
        .execute::<RecursiveCanonical>(&mut ctx)
        .map_err(read_error)?
        .0
        .into_array();
    if deeper_than(&decoded, MAX_DEPTH) {
        return Err(atoms::resource_limit());
    }
    Ok(decoded)
}
