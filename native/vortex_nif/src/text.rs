//! Writes columns of long text, such as documents or encoded bytes.
//!
//! The upstream writer counts in rows: it compresses the first 8,192 of them only to see whether
//! a dictionary helps, tries each encoding on at least 1,024 of them, and gives one thread the
//! 8,192 rows of a block. With short text that is little work. With 4,000 bytes a row it
//! compresses most of the column several times over, and mostly on one thread.
//!
//! [`LongText`] looks at the first rows of a column. If they are long, it writes blocks of a few
//! megabytes, and picks the encoding of each from pieces of its rows. If some of them repeat, it
//! writes dictionaries as upstream does, but finds that out from hashes and compresses only the
//! distinct values. A column of short text goes through the upstream writer and gives the same
//! bytes as before.

use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use futures::StreamExt;
use hashbrown::{DefaultHashBuilder, HashSet};
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::{ChunkedArray, DictArray, VarBinViewArray};
use vortex::array::builders::dict::dict_encode_by_frequency;
use vortex::array::{ArrayId, ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::layout::layouts::compressed::CompressorPlugin;
use vortex::layout::segments::SegmentSinkRef;
use vortex::layout::sequence::{
    SendableSequentialStream, SequencePointer, SequentialStreamAdapter, SequentialStreamExt,
};
use vortex::layout::{LayoutRef, LayoutStrategy, LayoutWriterContext};
use vortex::session::VortexSession;
use vortex_btrblocks::{
    ArrayAndStats, BtrBlocksCompressor, BtrBlocksCompressorBuilder, CompressionSession,
    CompressorContext, Encoded, GenerateStatsOptions, Scheme, SchemeExt,
};
use vortex_compressor::builtins::IntDictScheme;
use vortex_compressor::scheme::{
    AncestorExclusion, CompressionEstimate, DeferredEstimate, DescendantExclusion, EstimateVerdict,
};

/// Rows of which the first ones decide how the column is written.
const PROBE_ROWS: usize = 8192;
/// Average bytes of a value from which text is long.
const LONG: usize = 256;
/// Bytes of long text in a block. An encoding learns a better dictionary from more text, but one
/// thread writes the whole block.
pub const BLOCK_BYTES: usize = 6 * 1024 * 1024;
/// Text repeats if a dictionary saves more than one in this many bytes.
const FEW_REPEATS: usize = 32;
/// Bytes, and bytes of a row, from which the encoding of a block is picked.
const SAMPLE_BYTES: usize = 512 * 1024;
const PIECE_BYTES: usize = 2048;

pub fn is_text(dtype: &DType) -> bool {
    matches!(dtype, DType::Utf8(_) | DType::Binary(_))
}

/// The long text of a column.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Long {
    /// Hardly any of it repeats. Has the average bytes of a value.
    Distinct(usize),
    Repeating,
    /// A dictionary of `BLOCK_BYTES` saves at least half of it. A larger dictionary makes the
    /// file smaller, but takes longer to read for a single row, so it has to be worth it.
    MostlyRepeating,
}

/// Picks the writer of a text column.
pub struct LongText {
    /// Writes a column as upstream does.
    short: Arc<dyn LayoutStrategy>,
    /// Makes the writer of long text.
    #[allow(clippy::type_complexity)]
    long: Box<dyn Fn(Long) -> Arc<dyn LayoutStrategy> + Send + Sync>,
}

impl LongText {
    pub fn new(
        short: Arc<dyn LayoutStrategy>,
        long: impl Fn(Long) -> Arc<dyn LayoutStrategy> + Send + Sync + 'static,
    ) -> Self {
        Self {
            short,
            long: Box::new(long),
        }
    }
}

#[async_trait]
impl LayoutStrategy for LongText {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        mut stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let dtype = stream.dtype().clone();
        let mut first = Vec::new();
        let mut rows = 0;
        while rows < PROBE_ROWS {
            let Some(chunk) = stream.next().await else {
                break;
            };
            let (id, chunk) = chunk?;
            rows += chunk.len();
            first.push((id, chunk));
        }
        let long = if is_text(&dtype) && rows > 0 {
            let chunks: Vec<_> = first.iter().map(|(_, chunk)| chunk.clone()).collect();
            let probe = ChunkedArray::try_new(chunks, dtype.clone())?
                .into_array()
                .slice(0..rows.min(PROBE_ROWS))?;
            let mut ctx = session.create_execution_ctx();
            // A dictionary starts again when it is full.
            Values::new(&probe, &mut ctx)?.long(BLOCK_BYTES)
        } else {
            None
        };
        let stream = futures::stream::iter(first.into_iter().map(Ok)).chain(stream);
        let stream = SequentialStreamAdapter::new(dtype, stream).sendable();
        let long = long.map(|long| (self.long)(long));
        long.as_ref()
            .unwrap_or(&self.short)
            .write_stream(ctx, segment_sink, stream, eof, session)
            .await
    }
}

/// The values of a text array, without its nulls.
struct Values {
    array: VarBinViewArray,
    valid: Vec<usize>,
    bytes: usize,
}

impl Values {
    fn new(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let array = array.clone().execute::<VarBinViewArray>(ctx)?;
        let mask = array.validity()?.execute_mask(array.len(), ctx)?;
        let valid: Vec<usize> = (0..array.len()).filter(|&row| mask.value(row)).collect();
        let bytes = valid
            .iter()
            .map(|&row| array.views()[row].len() as usize)
            .sum();
        Ok(Self {
            array,
            valid,
            bytes,
        })
    }

    fn value(&self, row: usize) -> &[u8] {
        let view = &self.array.views()[row];
        if view.is_inlined() {
            view.as_inlined().value()
        } else {
            let view = view.as_view();
            &self.array.buffer(view.buffer_index as usize).as_slice()[view.as_range()]
        }
    }

    /// Whether the values are long, and repeat until `limit` bytes of distinct ones.
    fn long(&self, limit: usize) -> Option<Long> {
        let length = self.bytes.checked_div(self.valid.len())?;
        if length < LONG {
            return None;
        }
        let build = DefaultHashBuilder::default();
        let mut seen = HashSet::with_capacity(self.valid.len());
        let (mut distinct, mut repeated) = (0, 0);
        for &row in &self.valid {
            let value = self.value(row);
            let mut hasher = build.build_hasher();
            hasher.write(value);
            if seen.insert(hasher.finish()) {
                distinct += value.len();
                if distinct > limit {
                    break;
                }
            } else {
                repeated += value.len();
            }
        }
        Some(if repeated >= distinct {
            Long::MostlyRepeating
        } else if repeated > (distinct + repeated) / FEW_REPEATS {
            Long::Repeating
        } else {
            Long::Distinct(length)
        })
    }

    /// Pieces of values from all over the array.
    fn sample(&self) -> ArrayRef {
        let length = (self.bytes / self.valid.len().max(1)).clamp(1, PIECE_BYTES);
        let pieces = (SAMPLE_BYTES / length).min(self.valid.len());
        let mut sample = Vec::with_capacity(pieces);
        for piece in 0..pieces {
            let value = self.value(self.valid[piece * self.valid.len() / pieces]);
            // Text often starts the same way, so the pieces start at different places.
            let room = value.len().saturating_sub(PIECE_BYTES);
            let start = room * (piece * 7 % 16) / 15;
            let end = (start + PIECE_BYTES).min(value.len());
            sample.push(&value[boundary(value, start)..boundary(value, end)]);
        }
        VarBinViewArray::from_iter(sample.into_iter().map(Some), self.array.dtype().clone())
            .into_array()
    }
}

/// The next place at which UTF-8 can be cut.
fn boundary(value: &[u8], mut at: usize) -> usize {
    while value.get(at).is_some_and(|byte| byte & 0xC0 == 0x80) {
        at += 1;
    }
    at
}

/// A scheme that was already picked. Upstream would try it on 1,024 rows again.
#[derive(Debug)]
struct Picked(&'static dyn Scheme);

impl Scheme for Picked {
    fn scheme_name(&self) -> &'static str {
        self.0.scheme_name()
    }

    fn matches(&self, canonical: &Canonical) -> bool {
        self.0.matches(canonical)
    }

    fn produced_encodings(&self) -> Vec<ArrayId> {
        self.0.produced_encodings()
    }

    fn stats_options(&self) -> GenerateStatsOptions {
        self.0.stats_options()
    }

    fn num_children(&self) -> usize {
        self.0.num_children()
    }

    fn descendant_exclusions(&self) -> Vec<DescendantExclusion> {
        self.0.descendant_exclusions()
    }

    fn ancestor_exclusions(&self) -> Vec<AncestorExclusion> {
        self.0.ancestor_exclusions()
    }

    fn expected_compression_ratio(
        &self,
        _data: &ArrayAndStats,
        _compress_ctx: CompressorContext,
        _exec_ctx: &mut ExecutionCtx,
    ) -> CompressionEstimate {
        CompressionEstimate::Deferred(DeferredEstimate::Callback(Box::new(|_, _, _, _, _| {
            Ok(EstimateVerdict::AlwaysUse)
        })))
    }

    fn encode(
        &self,
        data: &ArrayAndStats,
        compress_ctx: &CompressorContext,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<Encoded> {
        self.0.encode(data, compress_ctx, exec_ctx)
    }
}

/// The schemes for long text that an encoding is picked from.
static PICKED: LazyLock<Vec<Picked>> = LazyLock::new(|| {
    let names = [
        "vortex.string.fsst",
        "vortex.string.onpair",
        "vortex.string.zstd",
        "vortex.binary.zstd",
    ];
    let schemes = CompressionSession::default().schemes();
    schemes
        .into_iter()
        .filter(|scheme| names.contains(&scheme.scheme_name()))
        .map(Picked)
        .collect()
});

/// Compresses blocks of long text with the encoding that is best for a sample of them.
pub struct LongTextCompressor {
    /// Compresses short text and statistics.
    full: BtrBlocksCompressor,
    /// Compresses the codes of a dictionary, for which another dictionary is of no use.
    codes: BtrBlocksCompressor,
    /// Leaves the text as it is.
    plain: BtrBlocksCompressor,
    candidates: Vec<(&'static Picked, BtrBlocksCompressor)>,
}

impl LongTextCompressor {
    /// Picks from the schemes that `builder` allows.
    pub fn new(builder: &BtrBlocksCompressorBuilder) -> Self {
        // Not the dictionary either, whose estimate reads all of the text.
        let dictionaries = CompressionSession::default().schemes().into_iter();
        let dictionaries = dictionaries
            .filter(|scheme| {
                matches!(
                    scheme.scheme_name(),
                    "vortex.string.dict" | "vortex.binary.dict"
                )
            })
            .map(|scheme| scheme.id());
        let plain = builder
            .clone()
            .exclude_schemes(PICKED.iter().map(SchemeExt::id).chain(dictionaries));
        Self {
            full: builder.clone().build(),
            codes: builder
                .clone()
                .exclude_schemes([IntDictScheme.id()])
                .build(),
            candidates: PICKED
                .iter()
                .map(|scheme| (scheme, plain.clone().with_new_scheme(scheme).build()))
                .collect(),
            plain: plain.build(),
        }
    }
}

impl LongTextCompressor {
    /// Compresses long text of which hardly any repeats.
    fn distinct(
        &self,
        text: &ArrayRef,
        values: &Values,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let sample = values.sample();
        let mut best = (self.plain.compress(&sample, ctx)?.nbytes(), &self.plain);
        for (scheme, compressor) in &self.candidates {
            let compressed = compressor.compress(&sample, ctx)?;
            // A block shares its dictionary among many more rows.
            let bytes = compressed.nbytes() - scheme.0.fixed_nbytes(&compressed);
            if bytes < best.0 {
                best = (bytes, compressor);
            }
        }
        best.1.compress(text, ctx)
    }
}

impl CompressorPlugin for LongTextCompressor {
    fn compress_chunk(&self, chunk: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        match chunk.dtype() {
            DType::Utf8(_) | DType::Binary(_) => {}
            DType::Primitive(..) => return self.codes.compress(chunk, ctx),
            _ => return self.full.compress(chunk, ctx),
        }
        let values = Values::new(chunk, ctx)?;
        match values.long(usize::MAX) {
            None => self.full.compress(chunk, ctx),
            Some(Long::Distinct(_)) => self.distinct(chunk, &values, ctx),
            Some(Long::Repeating | Long::MostlyRepeating) => {
                let dictionary = dict_encode_by_frequency(chunk, ctx)?;
                let distinct = Values::new(dictionary.values(), ctx)?;
                let distinct = self.distinct(dictionary.values(), &distinct, ctx)?;
                let codes = self.codes.compress(dictionary.codes(), ctx)?;
                Ok(DictArray::try_new(codes, distinct)?.into_array())
            }
        }
    }
}

/// Tells the upstream writer to use a dictionary, by giving it one.
pub fn dictionary(chunk: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    Ok(dict_encode_by_frequency(chunk, ctx)?.into_array())
}
