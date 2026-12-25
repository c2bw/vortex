//! Validated writer policy shared by the local writer, binary serialization and S3 writes.
//!
//! The edition selects the set of encodings a file may contain; it is an enforced guarantee
//! because every compressor scheme is filtered by the session's enabled editions. The
//! compression preset and block sizes only influence layout and size within that set.

use std::sync::{Arc, OnceLock};

use rustler::{Atom, Binary, Decoder, Encoder, Env, Term};
use vortex::array::{ArrayRef, ExecutionCtx};
use vortex::buffer::ByteBuffer;
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::dtype::{DType, Field, FieldPath};
use vortex::editions::{
    CORE_2025_05_0, CORE_2025_06_0, CORE_2025_10_0, CORE_2026_08_0, CORE_2026_08_1, CORE_2026_08_2,
    CORE_2026_08_3, EditionId, EditionSessionExt,
};
use vortex::file::{VortexWriteOptions, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::layout::LayoutStrategy;
use vortex::session::VortexSession;

use crate::{atoms, engine, request, text};

pub const DEFAULT_EDITION: EditionId = CORE_2026_08_3;
const EDITIONS: [EditionId; 7] = [
    CORE_2025_05_0,
    CORE_2025_06_0,
    CORE_2025_10_0,
    CORE_2026_08_0,
    CORE_2026_08_1,
    CORE_2026_08_2,
    CORE_2026_08_3,
];
const DEFAULT_ROWS: usize = 8192;
const DEFAULT_BYTES: u64 = 1024 * 1024;
const MAX_COLUMN_OVERRIDES: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Compression {
    Default,
    Compact,
    None,
}

impl Compression {
    fn decode(atom: Atom) -> Result<Self, Atom> {
        if atom == atoms::default() {
            Ok(Self::Default)
        } else if atom == atoms::compact() {
            Ok(Self::Compact)
        } else if atom == atoms::none() {
            Ok(Self::None)
        } else {
            Err(atoms::unsupported_operation())
        }
    }

    fn builder(self, session: &VortexSession) -> BtrBlocksCompressorBuilder {
        match self {
            Self::Default => BtrBlocksCompressorBuilder::from_session(session),
            Self::Compact => BtrBlocksCompressorBuilder::from_session(session).with_compact(),
            // No schemes: chunks keep their canonical encodings.
            Self::None => BtrBlocksCompressorBuilder::empty(),
        }
    }
}

/// `{edition, compression, rows_per_block, bytes_per_block, [{column, compression}],
/// allow_unknown_extensions, [{key, metadata}]}`
pub type Settings = (
    String,
    Atom,
    usize,
    u64,
    Vec<(String, Atom)>,
    bool,
    Vec<(String, Bytes)>,
);

/// Bytes that are kept beyond the call that passes them.
pub struct Bytes(ByteBuffer);

impl<'a> Decoder<'a> for Bytes {
    fn decode(term: Term<'a>) -> rustler::NifResult<Self> {
        let bytes: Binary = term.decode()?;
        Ok(Self(ByteBuffer::copy_from(bytes.as_slice())))
    }
}

pub struct Policy {
    edition: EditionId,
    compression: Compression,
    rows: usize,
    bytes: u64,
    columns: Vec<(String, Compression)>,
    unknown_extensions: bool,
    metadata: Vec<(String, Bytes)>,
}

static EDITION_SESSIONS: [OnceLock<VortexSession>; 7] = [
    OnceLock::new(),
    OnceLock::new(),
    OnceLock::new(),
    OnceLock::new(),
    OnceLock::new(),
    OnceLock::new(),
    OnceLock::new(),
];

fn edition_session(edition: EditionId) -> Result<VortexSession, Atom> {
    let idx = EDITIONS
        .iter()
        .position(|id| *id == edition)
        .ok_or_else(atoms::unsupported_operation)?;
    if let Some(session) = EDITION_SESSIONS[idx].get() {
        return Ok(session.clone());
    }
    let executor = request::executor()?;
    let _entered = executor.runtime.enter();
    let session = engine::session();
    session
        .enable_edition(edition)
        .map_err(|_| atoms::internal())?;
    let _ = EDITION_SESSIONS[idx].set(session.clone());
    Ok(session)
}

fn parse_edition(name: &str) -> Option<EditionId> {
    match name {
        "core2025.05.0" => Some(CORE_2025_05_0),
        "core2025.06.0" => Some(CORE_2025_06_0),
        "core2025.10.0" => Some(CORE_2025_10_0),
        "core2026.08.0" => Some(CORE_2026_08_0),
        "core2026.08.1" => Some(CORE_2026_08_1),
        "core2026.08.2" => Some(CORE_2026_08_2),
        "core2026.08.3" => Some(CORE_2026_08_3),
        _ => None,
    }
}

impl Policy {
    pub fn decode(settings: Settings) -> Result<Self, Atom> {
        let (edition, compression, rows, bytes, columns, unknown_extensions, metadata) = settings;
        let edition = parse_edition(&edition).ok_or_else(atoms::unsupported_operation)?;
        if rows == 0 || rows > 1_000_000 || bytes == 0 || columns.len() > MAX_COLUMN_OVERRIDES {
            return Err(atoms::resource_limit());
        }
        let columns = columns
            .into_iter()
            .map(|(name, compression)| Ok((name, Compression::decode(compression)?)))
            .collect::<Result<Vec<_>, Atom>>()?;
        Ok(Self {
            edition,
            compression: Compression::decode(compression)?,
            rows,
            bytes,
            columns,
            unknown_extensions,
            metadata,
        })
    }

    fn is_default(&self) -> bool {
        self.compression == Compression::Default
            && self.rows == DEFAULT_ROWS
            && self.bytes == DEFAULT_BYTES
            && self.columns.is_empty()
    }

    fn strategy(&self, session: &VortexSession, compression: Compression) -> WriteStrategyBuilder {
        WriteStrategyBuilder::from_session(session)
            .with_row_block_size(self.rows)
            .with_data_block_target_bytes(Some(self.bytes))
            .with_btrblocks_builder(compression.builder(session))
    }

    /// Writes a column of `dtype`, and the columns of text in it as `text` describes.
    fn column(
        &self,
        session: &VortexSession,
        compression: Compression,
        dtype: &DType,
    ) -> Arc<dyn LayoutStrategy> {
        if text::is_text(dtype) {
            return self.text(session, compression);
        }
        let mut builder = self.strategy(session, compression);
        for path in text_fields(dtype) {
            builder = builder.with_field_writer(path, self.text(session, compression));
        }
        builder.build()
    }

    fn text(&self, session: &VortexSession, compression: Compression) -> Arc<dyn LayoutStrategy> {
        let short = self.strategy(session, compression).build();
        if compression == Compression::None {
            return short;
        }
        // Whole blocks give smaller files, which the compact preset is for.
        let block = (compression == Compression::Default).then_some(text::BLOCK_BYTES);
        let rows = self.rows;
        // A block has at least half of its bytes, so that small ones are merged.
        let bytes = self.bytes.max(block.unwrap_or(0) as u64 / 2);
        let codes = self.bytes;
        let session = session.clone();
        Arc::new(text::LongText::new(short, move |long| {
            let builder = WriteStrategyBuilder::from_session(&session).with_compressor(
                text::LongTextCompressor::new(&compression.builder(&session)),
            );
            match long {
                text::Long::Distinct(length) => builder
                    .with_row_block_size(
                        block.map_or(rows, |block| rows.min(block / length).max(1)),
                    )
                    .with_data_block_target_bytes(Some(bytes))
                    // There is no dictionary to look for.
                    .with_probe_compressor(|chunk: &ArrayRef, _: &mut ExecutionCtx| {
                        Ok(chunk.clone())
                    })
                    .build(),
                text::Long::Repeating | text::Long::MostlyRepeating => {
                    let builder = builder
                        .with_row_block_size(rows)
                        .with_data_block_target_bytes(Some(codes))
                        .with_probe_compressor(text::dictionary);
                    if long == text::Long::MostlyRepeating {
                        builder.with_dict_max_bytes(text::BLOCK_BYTES).build()
                    } else {
                        builder.build()
                    }
                }
            }
        }))
    }

    /// Builds write options under this policy. Rejects a schema `dtype` the edition
    /// cannot represent, or a column override naming no top-level field, before any output
    /// is created.
    pub fn options(&self, dtype: &DType) -> Result<VortexWriteOptions, Atom> {
        let session = edition_session(self.edition)?;
        let mut options = session.write_options();
        if self.unknown_extensions {
            // Extension dtypes outside the edition (custom logical types) are written as
            // stored. Encodings remain limited to the edition by the compressor.
            options = options.disable_editions();
        }
        for (key, value) in &self.metadata {
            options = options.with_metadata_segment(key.as_str(), value.0.clone());
        }
        options
            .validate_metadata()
            .map_err(|_| atoms::resource_limit())?;
        options
            .validate_dtype(dtype)
            .map_err(|_| atoms::unsupported_type())?;
        let fields: Vec<(&str, DType)> = engine::schema_fields(dtype)
            .map(Iterator::collect)
            .unwrap_or_default();
        let mut columns = Vec::with_capacity(self.columns.len());
        for (name, compression) in &self.columns {
            let field = fields.iter().find(|(field, _)| field == name);
            let (name, dtype) = field.ok_or_else(atoms::schema_mismatch)?;
            columns.push((*name, self.column(&session, *compression, dtype)));
        }
        if text::is_text(dtype) {
            return Ok(options.with_strategy(self.text(&session, self.compression)));
        }
        let mut text = text_fields(dtype);
        text.retain(|path| {
            !columns
                .iter()
                .any(|(name, _)| path.starts_with_field(&Field::from(*name)))
        });
        if self.is_default() && text.is_empty() {
            return Ok(options);
        }
        let mut builder = self.strategy(&session, self.compression);
        for path in text {
            builder = builder.with_field_writer(path, self.text(&session, self.compression));
        }
        for (name, writer) in columns {
            builder = builder.with_field_writer(FieldPath::from_name(name), writer);
        }
        Ok(options.with_strategy(builder.build()))
    }
}

/// Paths of the text columns in a struct, also those in structs within it.
fn text_fields(dtype: &DType) -> Vec<FieldPath> {
    let mut found = Vec::new();
    let mut open = vec![(FieldPath::root(), dtype.clone())];
    while let Some((path, dtype)) = open.pop() {
        for (name, field) in engine::schema_fields(&dtype).into_iter().flatten() {
            let path = path.clone().push(name);
            if text::is_text(&field) {
                found.push(path);
            } else {
                open.push((path, field));
            }
        }
    }
    found
}

/// Returns `{editions, default_edition, compression_presets}` supported by this build.
#[rustler::nif]
fn writer_policies(env: Env<'_>) -> Term<'_> {
    let editions: Vec<String> = EDITIONS.iter().map(ToString::to_string).collect();
    (
        editions,
        DEFAULT_EDITION.to_string(),
        vec![atoms::default(), atoms::compact(), atoms::none()],
    )
        .encode(env)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edition_names_match_display() {
        for id in EDITIONS {
            assert_eq!(parse_edition(&id.to_string()), Some(id));
        }
        assert_eq!(parse_edition("core2099.01.0"), None);
    }
}
