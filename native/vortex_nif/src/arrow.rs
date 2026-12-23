use crate::request::{caught, guarded, guarded_term};
use std::io::{Cursor, ErrorKind, Write};
use std::path::Path;
use std::sync::Mutex;

use arrow_array::{RecordBatch, StructArray};
use arrow_buffer::Buffer;
use arrow_ipc::reader::{FileReader, StreamDecoder};
use arrow_ipc::writer::{FileWriter, StreamWriter};
use arrow_ipc::{MessageHeader, root_as_message};
use arrow_schema::{DataType, Field, Fields, Schema};
use rustler::{Atom, Binary, Encoder, Env, LocalPid, Resource, ResourceArc, Term};
use vortex::array::arrays::ChunkedArray;
use vortex::array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex::arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex::dtype::DType;

use crate::{Array, atoms, convert, engine, request, scan::Plan};

const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
const MAX_METADATA_BYTES: usize = 1024 * 1024;
/// Total decompressed bytes one compressed message may declare.
const MAX_DECODED_BYTES: usize = 256 * 1024 * 1024;
const MAX_BATCHES_PER_CHUNK: usize = 4096;

struct IpcDecoder {
    owner: LocalPid,
    state: Mutex<Option<Decoding>>,
}

struct Decoding {
    decoder: StreamDecoder,
    pending: Vec<u8>,
    end: bool,
    strict: bool,
    dictionary_bytes: usize,
    dtype: Option<DType>,
}

#[rustler::resource_impl]
impl Resource for IpcDecoder {}

#[rustler::nif]
fn ipc_decoder_open(env: Env<'_>, strict: bool) -> Term<'_> {
    ResourceArc::new(IpcDecoder {
        owner: env.pid(),
        state: Mutex::new(Some(Decoding {
            decoder: StreamDecoder::new(),
            pending: Vec::new(),
            end: false,
            strict,
            dictionary_bytes: 0,
            dtype: None,
        })),
    })
    .encode(env)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn ipc_decoder_feed<'a>(
    env: Env<'a>,
    handle: ResourceArc<IpcDecoder>,
    data: Binary<'a>,
) -> Term<'a> {
    guarded_term(env, || {
        with_mismatch(env, feed(env.pid(), handle, data.as_slice()))
    })
}

fn feed(
    owner: LocalPid,
    handle: ResourceArc<IpcDecoder>,
    data: &[u8],
) -> Result<Vec<ResourceArc<Array>>, Atom> {
    if handle.owner != owner {
        return Err(atoms::not_owner());
    }
    let mut slot = handle.state.lock().map_err(|_| atoms::internal())?;
    let mut state = slot.take().ok_or_else(atoms::closed)?;
    let result = state.feed(data);
    if result.is_ok() {
        *slot = Some(state);
    }
    result
}

impl Decoding {
    fn feed(&mut self, data: &[u8]) -> Result<Vec<ResourceArc<Array>>, Atom> {
        if self.pending.len().saturating_add(data.len()) > MAX_MESSAGE_BYTES + MAX_METADATA_BYTES {
            return Err(atoms::resource_limit());
        }
        self.pending.extend_from_slice(data);
        let mut consumed = 0usize;
        let mut batches = Vec::new();
        let session = &request::executor()?.session;
        while consumed < self.pending.len() {
            if self.end {
                return Err(atoms::invalid_format());
            }
            let remaining = &self.pending[consumed..];
            let Some(frame) = frame(remaining)? else {
                break;
            };
            let mut buffer = Buffer::from(remaining[..frame.bytes].to_vec());
            self.end = frame.end;
            if frame.dictionary {
                self.dictionary_bytes = self.dictionary_bytes.saturating_add(frame.bytes);
                if self.dictionary_bytes > MAX_MESSAGE_BYTES {
                    return Err(atoms::resource_limit());
                }
            }
            let batch = self
                .decoder
                .decode(&mut buffer)
                .map_err(|_| atoms::invalid_format())?;
            if !buffer.is_empty() {
                return Err(atoms::invalid_format());
            }
            consumed += frame.bytes;
            if self.dtype.is_none()
                && let Some(schema) = self.decoder.schema()
            {
                self.dtype = Some(checked_dtype(&schema, self.strict)?);
            }
            if let Some(batch) = batch {
                if batches.len() >= MAX_BATCHES_PER_CHUNK || batch.num_rows() > 1_000_000 {
                    return Err(atoms::resource_limit());
                }
                let schema = batch.schema();
                let array = session
                    .arrow()
                    .from_arrow_record_batch(batch, &schema)
                    .map_err(|_| atoms::unsupported_type())?;
                batches.push(ResourceArc::new(Array::new(array)));
            }
        }
        self.pending.drain(..consumed);
        Ok(batches)
    }
}

struct Frame {
    bytes: usize,
    end: bool,
    dictionary: bool,
}

fn frame(data: &[u8]) -> Result<Option<Frame>, Atom> {
    let Some(header) = data.first_chunk::<4>() else {
        return Ok(None);
    };
    let (meta, head) = if header == &[0xff; 4] {
        let Some(length) = data.get(4..8).and_then(|bytes| bytes.first_chunk::<4>()) else {
            return Ok(None);
        };
        (u32::from_le_bytes(*length) as usize, 8)
    } else {
        (u32::from_le_bytes(*header) as usize, 4)
    };
    if meta == 0 {
        return Ok(Some(Frame {
            bytes: head,
            end: true,
            dictionary: false,
        }));
    }
    if meta > MAX_METADATA_BYTES {
        return Err(atoms::resource_limit());
    }
    let Some(metadata) = data.get(head..head + meta) else {
        return Ok(None);
    };
    let message = root_as_message(metadata).map_err(|_| atoms::invalid_format())?;
    let dictionary = message.header_type() == MessageHeader::DictionaryBatch;
    let batch = match message.header_type() {
        MessageHeader::Schema if message.header_as_schema().is_some() => None,
        MessageHeader::RecordBatch => Some(
            message
                .header_as_record_batch()
                .ok_or_else(atoms::invalid_format)?,
        ),
        MessageHeader::DictionaryBatch => Some(
            message
                .header_as_dictionary_batch()
                .and_then(|dictionary| dictionary.data())
                .ok_or_else(atoms::invalid_format)?,
        ),
        _ => return Err(atoms::invalid_format()),
    };
    if let Some(batch) = batch
        && !(0..=1_000_000).contains(&batch.length())
    {
        return Err(atoms::resource_limit());
    }
    let body = usize::try_from(message.bodyLength()).map_err(|_| atoms::invalid_format())?;
    if body > MAX_MESSAGE_BYTES {
        return Err(atoms::resource_limit());
    }
    let bytes = head + meta + body;
    if data.len() < bytes {
        return Ok(None);
    }
    if let Some(batch) = batch
        && batch.compression().is_some()
    {
        compressed_bounds(&batch, &data[head + meta..bytes])?;
    }
    Ok(Some(Frame {
        bytes,
        end: false,
        dictionary,
    }))
}

/// Checks a compressed body before arrow-ipc decodes it: every buffer lies inside the body
/// and the decompressed lengths its 8-byte prefixes declare stay within
/// `MAX_DECODED_BYTES` in total. arrow-ipc then reads at most each declared length.
fn compressed_bounds(batch: &arrow_ipc::RecordBatch, body: &[u8]) -> Result<(), Atom> {
    use arrow_ipc::CompressionType;
    let codec = batch.compression().map(|compression| compression.codec());
    if !matches!(
        codec,
        Some(CompressionType::LZ4_FRAME | CompressionType::ZSTD)
    ) {
        return Err(atoms::unsupported_operation());
    }
    let mut decoded = 0usize;
    for buffer in batch.buffers().into_iter().flatten() {
        let (offset, length) = (
            usize::try_from(buffer.offset()).map_err(|_| atoms::invalid_format())?,
            usize::try_from(buffer.length()).map_err(|_| atoms::invalid_format())?,
        );
        let end = offset
            .checked_add(length)
            .ok_or_else(atoms::invalid_format)?;
        let bytes = body.get(offset..end).ok_or_else(atoms::invalid_format)?;
        if length == 0 {
            continue;
        }
        let prefix = bytes.first_chunk::<8>().ok_or_else(atoms::invalid_format)?;
        let declared = match i64::from_le_bytes(*prefix) {
            // The buffer is stored uncompressed after the prefix.
            -1 => length - 8,
            size if size >= 0 => usize::try_from(size).map_err(|_| atoms::resource_limit())?,
            _ => return Err(atoms::invalid_format()),
        };
        decoded = decoded
            .checked_add(declared)
            .filter(|total| *total <= MAX_DECODED_BYTES)
            .ok_or_else(atoms::resource_limit)?;
    }
    Ok(())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn ipc_decoder_finish(env: Env<'_>, handle: ResourceArc<IpcDecoder>) -> Term<'_> {
    guarded(env, || finish_decode(env.pid(), handle))
}

fn finish_decode(
    owner: LocalPid,
    handle: ResourceArc<IpcDecoder>,
) -> Result<ResourceArc<Array>, Atom> {
    if handle.owner != owner {
        return Err(atoms::not_owner());
    }
    let mut state = handle
        .state
        .lock()
        .map_err(|_| atoms::internal())?
        .take()
        .ok_or_else(atoms::closed)?;
    if !state.end || !state.pending.is_empty() {
        return Err(atoms::invalid_format());
    }
    state
        .decoder
        .finish()
        .map_err(|_| atoms::invalid_format())?;
    let dtype = state.dtype.ok_or_else(atoms::invalid_format)?;
    Ok(ResourceArc::new(Array::new(combine(dtype, vec![])?)))
}

pub fn combine(dtype: DType, mut chunks: Vec<ArrayRef>) -> Result<ArrayRef, Atom> {
    if chunks.len() == 1 && chunks[0].dtype() == &dtype {
        return chunks.pop().ok_or_else(atoms::internal);
    }
    ChunkedArray::try_new(chunks, dtype)
        .map(IntoArray::into_array)
        .map_err(|_| atoms::schema_mismatch())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_concat(
    env: Env<'_>,
    schema: ResourceArc<Array>,
    chunks: Vec<ResourceArc<Array>>,
    limits: (u64, u64),
) -> Term<'_> {
    guarded(env, || concat(schema, chunks, limits))
}

fn concat(
    schema: ResourceArc<Array>,
    chunks: Vec<ResourceArc<Array>>,
    limits: (u64, u64),
) -> Result<ResourceArc<Array>, Atom> {
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut arrays = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        rows = rows.saturating_add(chunk.0.len() as u64);
        bytes = bytes.saturating_add(chunk.0.nbytes());
        if rows > limits.0 || bytes > limits.1 {
            return Err(atoms::resource_limit());
        }
        arrays.push(chunk.0.clone());
    }
    Ok(ResourceArc::new(Array::new(combine(
        schema.0.dtype().clone(),
        arrays,
    )?)))
}

fn checked_dtype(schema: &Schema, strict: bool) -> Result<DType, Atom> {
    fn fields_valid(fields: &Fields, depth: usize) -> bool {
        let mut names = std::collections::HashSet::with_capacity(fields.len().min(1024));
        fields.len() <= convert::MAX_FIELDS
            && fields.iter().all(|field| {
                names.insert(field.name()) && field_type_valid(field.data_type(), depth + 1)
            })
    }

    fn field_type_valid(dtype: &DataType, depth: usize) -> bool {
        if depth > 32 {
            return false;
        }
        match dtype {
            DataType::Struct(fields) => fields_valid(fields, depth),
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _) => field_type_valid(field.data_type(), depth + 1),
            DataType::Dictionary(_, data) => field_type_valid(data, depth + 1),
            _ => true,
        }
    }

    if !fields_valid(schema.fields(), 0) {
        return Err(atoms::schema_mismatch());
    }
    let session = &request::executor()?.session;
    let arrow = session.arrow();
    let dtype = arrow
        .from_arrow_schema(schema)
        .map_err(|_| atoms::unsupported_type())?;
    if strict {
        let roundtrip = arrow
            .to_arrow_schema(&dtype)
            .map_err(|_| atoms::unsupported_type())?;
        if roundtrip != *schema {
            let detail = first_difference(schema.fields(), roundtrip.fields(), "")
                .unwrap_or_else(|| ("".into(), "schema metadata changes".into()));
            MISMATCH.with(|slot| *slot.borrow_mut() = Some(detail));
            return Err(atoms::schema_mismatch());
        }
    }
    Ok(dtype)
}

thread_local! {
    /// The field path and reason of the last strict-mode mismatch on this thread, taken by
    /// the NIF that triggered it before it returns.
    static MISMATCH: std::cell::RefCell<Option<(String, String)>> =
        const { std::cell::RefCell::new(None) };
}

/// Encodes a result, attaching `%{path, reason}` to a strict-mode `schema_mismatch`.
fn with_mismatch<'a, T: Encoder>(env: Env<'a>, result: Result<T, Atom>) -> Term<'a> {
    let detail = MISMATCH.with(|slot| slot.borrow_mut().take());
    match (result, detail) {
        (Err(code), Some((path, reason))) if code == atoms::schema_mismatch() => {
            let details = Term::map_from_pairs(
                env,
                &[
                    (atoms::path().encode(env), path.encode(env)),
                    (atoms::reason().encode(env), reason.encode(env)),
                ],
            );
            match details {
                Ok(details) => Err::<(), _>((code, details)).encode(env),
                Err(_) => Err::<(), _>(code).encode(env),
            }
        }
        (result, _) => result.encode(env),
    }
}

/// Finds the first field whose Arrow definition changes through Vortex, as a dotted path
/// (`[]` marks a list element) and a reason.
fn first_difference(
    original: &Fields,
    roundtrip: &Fields,
    prefix: &str,
) -> Option<(String, String)> {
    for (index, field) in original.iter().enumerate() {
        let path = if prefix.is_empty() {
            field.name().clone()
        } else {
            format!("{prefix}.{}", field.name())
        };
        let Some(other) = roundtrip.get(index) else {
            return Some((path, "field is dropped".into()));
        };
        if let Some(found) = field_difference(field, other, path) {
            return Some(found);
        }
    }
    None
}

fn field_difference(field: &Field, other: &Field, path: String) -> Option<(String, String)> {
    if field.name() != other.name() {
        return Some((path, format!("field name becomes {:?}", other.name())));
    }
    if field.is_nullable() != other.is_nullable() {
        return Some((
            path,
            format!(
                "nullable {} becomes {}",
                field.is_nullable(),
                other.is_nullable()
            ),
        ));
    }
    if field.metadata() != other.metadata() {
        return Some((path, "field metadata is not preserved".into()));
    }
    match (field.data_type(), other.data_type()) {
        (DataType::Struct(a), DataType::Struct(b)) => first_difference(a, b, &path),
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::ListView(a), DataType::ListView(b)) => {
            field_difference(a, b, format!("{path}[]"))
        }
        (DataType::FixedSizeList(a, n), DataType::FixedSizeList(b, m)) if n == m => {
            field_difference(a, b, format!("{path}[]"))
        }
        (a, b) if a != b => Some((path, format!("type {a} becomes {b}"))),
        _ => None,
    }
}

#[derive(Default)]
struct BoundedBytes {
    bytes: Vec<u8>,
    limit: usize,
}

impl BoundedBytes {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }

    fn drain(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.bytes)
    }
}

impl Write for BoundedBytes {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.bytes.len().saturating_add(data.len()) > self.limit {
            return Err(std::io::Error::from(ErrorKind::FileTooLarge));
        }
        self.bytes.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct IpcEncoder {
    owner: LocalPid,
    dtype: DType,
    state: Mutex<Option<StreamWriter<BoundedBytes>>>,
}

#[rustler::resource_impl]
impl Resource for IpcEncoder {}

#[rustler::nif(schedule = "DirtyCpu")]
fn ipc_encoder_open(
    env: Env<'_>,
    array: Option<ResourceArc<Array>>,
    plan: Option<ResourceArc<Plan>>,
    max_bytes: usize,
    compression: Atom,
) -> Term<'_> {
    guarded(env, || {
        open_encoder(env.pid(), array, plan, max_bytes, compression)
    })
}

/// Write options for `:none`, `:lz4` (LZ4 frame) or `:zstd` buffer compression.
fn write_options(compression: Atom) -> Result<arrow_ipc::writer::IpcWriteOptions, Atom> {
    use arrow_ipc::CompressionType;
    let codec = if compression == atoms::none() {
        None
    } else if compression == atoms::lz4() {
        Some(CompressionType::LZ4_FRAME)
    } else if compression == atoms::zstd() {
        Some(CompressionType::ZSTD)
    } else {
        return Err(atoms::unsupported_operation());
    };
    arrow_ipc::writer::IpcWriteOptions::default()
        .try_with_compression(codec)
        .map_err(|_| atoms::unsupported_operation())
}

fn open_encoder(
    owner: LocalPid,
    array: Option<ResourceArc<Array>>,
    plan: Option<ResourceArc<Plan>>,
    max_bytes: usize,
    compression: Atom,
) -> Result<ResourceArc<IpcEncoder>, Atom> {
    let dtype = match (array, plan) {
        (Some(array), None) => array.0.dtype().clone(),
        (None, Some(plan)) => plan.dtype().clone(),
        _ => return Err(atoms::schema_mismatch()),
    };
    let schema = export_schema(&dtype)?;
    let state = StreamWriter::try_new_with_options(
        BoundedBytes::new(max_bytes),
        &schema,
        write_options(compression)?,
    )
    .map_err(ipc_write_error)?;
    Ok(ResourceArc::new(IpcEncoder {
        owner,
        dtype,
        state: Mutex::new(Some(state)),
    }))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn ipc_encoder_push(
    env: Env<'_>,
    handle: ResourceArc<IpcEncoder>,
    array: ResourceArc<Array>,
) -> Term<'_> {
    let result = (|| {
        if handle.owner != env.pid() {
            return Err(atoms::not_owner());
        }
        if array.0.dtype() != &handle.dtype {
            return Err(atoms::schema_mismatch());
        }
        let mut state = handle.state.lock().map_err(|_| atoms::internal())?;
        let mut writer = state.take().ok_or_else(atoms::closed)?;
        let schema = export_schema(&handle.dtype)?;
        for chunk in array.0.to_array_iterator() {
            let chunk = chunk.map_err(crate::local::read_error)?;
            if chunk.nbytes() > writer.get_mut().limit as u64 {
                return Err(atoms::resource_limit());
            }
            writer
                .write(&record_batch(chunk, &schema)?)
                .map_err(ipc_write_error)?;
        }
        let bytes = writer.get_mut().drain();
        *state = Some(writer);
        Ok(convert::binary(env, &bytes))
    })();
    guarded(env, || result)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn ipc_encoder_finish(env: Env<'_>, handle: ResourceArc<IpcEncoder>) -> Term<'_> {
    let result = (|| {
        if handle.owner != env.pid() {
            return Err(atoms::not_owner());
        }
        let mut writer = handle
            .state
            .lock()
            .map_err(|_| atoms::internal())?
            .take()
            .ok_or_else(atoms::closed)?;
        writer.finish().map_err(ipc_write_error)?;
        Ok(convert::binary(env, &writer.get_mut().drain()))
    })();
    guarded(env, || result)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn ipc_file_decode<'a>(
    env: Env<'a>,
    bytes: Binary<'a>,
    strict: bool,
    limits: (u64, u64),
) -> Term<'a> {
    guarded_term(env, || {
        with_mismatch(env, decode_file(bytes.as_slice(), strict, limits))
    })
}

fn decode_file(bytes: &[u8], strict: bool, limits: (u64, u64)) -> Result<ResourceArc<Array>, Atom> {
    if bytes.len() as u64 > limits.1 {
        return Err(atoms::resource_limit());
    }
    let reader =
        FileReader::try_new(Cursor::new(bytes), None).map_err(|_| atoms::invalid_format())?;
    let session = &request::executor()?.session;
    let schema = reader.schema();
    let dtype = checked_dtype(&schema, strict)?;
    let mut chunks = Vec::new();
    let mut rows = 0u64;
    let mut bytes = 0u64;
    for batch in reader {
        let batch = batch.map_err(|_| atoms::invalid_format())?;
        rows = rows.saturating_add(batch.num_rows() as u64);
        if rows > limits.0 || chunks.len() >= MAX_BATCHES_PER_CHUNK {
            return Err(atoms::resource_limit());
        }
        let array = session
            .arrow()
            .from_arrow_record_batch(batch, &schema)
            .map_err(|_| atoms::unsupported_type())?;
        bytes = bytes.saturating_add(array.nbytes());
        if bytes > limits.1 {
            return Err(atoms::resource_limit());
        }
        chunks.push(array);
    }
    Ok(ResourceArc::new(Array::new(combine(dtype, chunks)?)))
}

#[rustler::nif(schedule = "DirtyIo")]
fn ipc_file_write(
    array: ResourceArc<Array>,
    path: String,
    max_bytes: usize,
    overwrite: bool,
    compression: Atom,
) -> Result<Atom, Atom> {
    caught(|| {
        let schema = export_schema(array.0.dtype())?;
        let options = write_options(compression)?;
        let path = Path::new(&path);
        let directory = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut temp = crate::writer::staging_builder()
            .prefix(".vortex-arrow-")
            .tempfile_in(directory)
            .map_err(|error| crate::local::io_error(&error))?;
        {
            let mut writer = FileWriter::try_new_with_options(temp.as_file_mut(), &schema, options)
                .map_err(ipc_write_error)?;
            for chunk in array.0.to_array_iterator() {
                let chunk = chunk.map_err(crate::local::read_error)?;
                if chunk.nbytes() > max_bytes as u64 {
                    return Err(atoms::resource_limit());
                }
                writer
                    .write(&record_batch(chunk, &schema)?)
                    .map_err(ipc_write_error)?;
            }
            writer.finish().map_err(ipc_write_error)?;
        }
        temp.as_file()
            .sync_all()
            .map_err(|error| crate::local::io_error(&error))?;
        if overwrite {
            crate::writer::keep_mode(temp.path(), Path::new(path));
            temp.persist(path)
        } else {
            temp.persist_noclobber(path)
        }
        .map_err(|error| crate::local::io_error(&error.error))?;
        std::fs::File::open(directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| atoms::commit_unknown())?;
        Ok(atoms::ok())
    })
}

fn export_schema(dtype: &DType) -> Result<Schema, Atom> {
    if dtype.as_struct_fields_opt().is_none() || dtype.is_nullable() {
        return Err(atoms::unsupported_type());
    }
    request::executor()?
        .session
        .arrow()
        .to_arrow_schema(dtype)
        .map_err(|_| atoms::unsupported_type())
}

fn record_batch(array: ArrayRef, schema: &Schema) -> Result<RecordBatch, Atom> {
    let mut ctx = request::executor()?.session.create_execution_ctx();
    let field = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let arrow = array
        .execute_arrow(Some(&field), &mut ctx)
        .map_err(|_| atoms::unsupported_type())?;
    let structure = arrow
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(atoms::unsupported_type)?;
    Ok(RecordBatch::from(structure))
}

fn ipc_write_error(error: arrow_schema::ArrowError) -> Atom {
    if matches!(error, arrow_schema::ArrowError::IoError(_, ref cause) if cause.kind() == ErrorKind::FileTooLarge)
    {
        atoms::resource_limit()
    } else {
        atoms::io()
    }
}

/// Reports how one dtype maps to Arrow: the Arrow type and field nullability it exports as,
/// and the dtype that Arrow type imports back as.
#[rustler::nif]
fn arrow_fidelity<'a>(env: Env<'a>, dtype: Term<'a>) -> Term<'a> {
    let result = (|| {
        let dtype = convert::dtype(dtype)?;
        let wrapped = DType::struct_([("x", dtype)], vortex::dtype::Nullability::NonNullable);
        let session = &request::executor()?.session;
        let arrow = session.arrow();
        let schema = arrow
            .to_arrow_schema(&wrapped)
            .map_err(|_| atoms::unsupported_type())?;
        let field = schema.field(0);
        let back = arrow
            .from_arrow_schema(&schema)
            .map_err(|_| atoms::unsupported_type())?;
        let back = engine::schema_fields(&back)
            .and_then(|mut fields| fields.next())
            .map(|(_, dtype)| dtype)
            .ok_or_else(atoms::internal)?;
        Ok::<_, Atom>((
            field.data_type().to_string(),
            field.is_nullable(),
            convert::schema(env, &back, 0),
        ))
    })();
    result.encode(env)
}
