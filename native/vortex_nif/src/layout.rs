//! Bounded inspection of a file's persisted layout.
//!
//! Everything here comes from the footer that `open` already decoded: the layout tree,
//! the segment map and file statistics. No segment payload is read. The result describes
//! the file as stored, which is distinct from the encoding tree of an array returned by a
//! scan (see `array_tree`).

use crate::request::caught;
use std::fmt::{self, Display, Formatter, Write};

use rustler::{Atom, Encoder, Env, ResourceArc, Term};
use vortex::array::stats::Precision;
use vortex::layout::LayoutRef;

use crate::local::File;
use crate::{atoms, convert};

const MAX_METADATA_BYTES: usize = 4096;

struct Metadata<'a>(&'a LayoutRef);

impl Display for Metadata<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.metadata_fmt(f)
    }
}

/// Formatter sink that stops accepting bytes once `limit` is reached, preventing unbounded
/// intermediate allocations when formatting large layout metadata.
struct BoundedWriter {
    buf: String,
    limit: usize,
}

impl BoundedWriter {
    fn new(limit: usize) -> Self {
        Self {
            buf: String::new(),
            limit,
        }
    }
}

impl Write for BoundedWriter {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let remaining = self.limit.saturating_sub(self.buf.len());
        if remaining == 0 {
            return Err(fmt::Error);
        }
        if s.len() <= remaining {
            self.buf.push_str(s);
            Ok(())
        } else {
            let mut cut = remaining;
            while !s.is_char_boundary(cut) {
                cut -= 1;
            }
            self.buf.push_str(&s[..cut]);
            Err(fmt::Error)
        }
    }
}

struct Walk<'a, 's> {
    env: Env<'a>,
    segments: &'s [vortex::file::SegmentSpec],
    max_depth: usize,
    nodes_left: usize,
    next_id: usize,
    truncated: Option<Atom>,
}

impl<'a> Walk<'a, '_> {
    fn node(&mut self, layout: &LayoutRef, name: &str, depth: usize) -> Result<Term<'a>, Atom> {
        let env = self.env;
        self.nodes_left -= 1;
        let id = self.next_id;
        self.next_id += 1;

        let mut writer = BoundedWriter::new(MAX_METADATA_BYTES);
        let _ = write!(writer, "{}", Metadata(layout));
        let metadata = writer.buf;

        let segments: Vec<Term> = layout
            .segment_ids()
            .into_iter()
            .map(|segment| {
                let index = *segment as usize;
                match self.segments.get(index) {
                    Some(spec) => (index, spec.offset, spec.length).encode(env),
                    None => (index, atoms::unknown(), atoms::unknown()).encode(env),
                }
            })
            .collect();

        let mut truncated = None;
        let mut children = Vec::new();
        let names: Vec<_> = layout.child_names().collect();
        let nested = layout.children().map_err(|_| atoms::invalid_format())?;
        if !nested.is_empty() {
            if depth + 1 >= self.max_depth {
                truncated = Some(atoms::depth());
            } else {
                for (index, child) in nested.iter().enumerate() {
                    if self.nodes_left == 0 {
                        truncated = Some(atoms::nodes());
                        break;
                    }
                    let child_name = names.get(index).map_or("", |name| name.as_ref());
                    children.push(self.node(child, child_name, depth + 1)?);
                }
            }
        }
        if truncated.is_some() && self.truncated.is_none() {
            self.truncated = truncated;
        }

        let pairs = [
            (atoms::id().encode(env), id.encode(env)),
            (atoms::name().encode(env), name.encode(env)),
            (
                atoms::encoding().encode(env),
                layout.encoding_id().to_string().encode(env),
            ),
            (
                atoms::dtype().encode(env),
                convert::schema(env, layout.dtype(), 0),
            ),
            (atoms::rows().encode(env), layout.row_count().encode(env)),
            (atoms::metadata().encode(env), metadata.encode(env)),
            (atoms::segments().encode(env), segments.encode(env)),
            (atoms::children().encode(env), children.encode(env)),
            (atoms::truncated().encode(env), truncated.encode(env)),
        ];
        Term::map_from_pairs(env, &pairs).map_err(|_| atoms::internal())
    }
}

fn statistics<'a>(env: Env<'a>, file: &vortex::file::VortexFile) -> Term<'a> {
    let Some(stats) = file.file_stats() else {
        return Vec::<Term>::new().encode(env);
    };
    let mut budget = 1024 * 1024;
    let entries: Vec<Term> = (0..stats.paths().len())
        .map(|index| {
            let (aggregates, _dtype) = stats.get(index);
            let path = stats.paths()[index].to_string();
            let values: Vec<Term> = aggregates
                .iter()
                .filter_map(|stat| {
                    let (precision, value) = match stat.value() {
                        Precision::Exact(value) => (atoms::exact(), value),
                        Precision::Inexact(value) => (atoms::inexact(), value),
                        Precision::Absent => return None,
                    };
                    let term = convert::scalar_output(
                        env,
                        value,
                        &mut budget,
                        0,
                        &convert::Style::default(),
                    )
                    .unwrap_or_else(|_| atoms::unknown().encode(env));
                    Some((stat.aggregate_fn().to_string(), precision, term).encode(env))
                })
                .collect();
            (path, values).encode(env)
        })
        .collect();
    entries.encode(env)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn file_layout(
    env: Env<'_>,
    file: ResourceArc<File>,
    max_depth: usize,
    max_nodes: usize,
) -> Result<Term<'_>, Atom> {
    caught(|| {
        if max_depth == 0 || max_nodes == 0 || max_depth > 256 || max_nodes > 100_000 {
            return Err(atoms::resource_limit());
        }
        let file = file.lease()?;
        let footer = file.footer();
        let segments = footer.segment_map();
        let mut walk = Walk {
            env,
            segments,
            max_depth,
            nodes_left: max_nodes,
            next_id: 0,
            truncated: None,
        };
        let root = walk.node(footer.layout(), "", 0)?;
        let segment_bytes: u64 = segments.iter().map(|spec| u64::from(spec.length)).sum();
        let pairs = [
            (atoms::rows().encode(env), file.row_count().encode(env)),
            (
                atoms::segment_count().encode(env),
                segments.len().encode(env),
            ),
            (
                atoms::segment_bytes().encode(env),
                segment_bytes.encode(env),
            ),
            (
                atoms::footer_bytes().encode(env),
                footer.approx_byte_size().encode(env),
            ),
            (atoms::statistics().encode(env), statistics(env, &file)),
            (atoms::layout().encode(env), root),
            (atoms::truncated().encode(env), walk.truncated.encode(env)),
            // The pinned footer does not record the writer edition.
            (
                atoms::edition().encode(env),
                atoms::unavailable().encode(env),
            ),
        ];
        Term::map_from_pairs(env, &pairs).map_err(|_| atoms::internal())
    })
}
