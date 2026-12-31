//! Vortex-native IPC: the upstream `vortex-ipc` message stream (a DType message followed by
//! Array messages). This is a different wire format from Arrow IPC (`arrow.rs`).

use crate::request::guarded;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;

use bytes::BytesMut;
use rustler::{Atom, Binary, Encoder, Env, LocalPid, NewBinary, Resource, ResourceArc, Term};
use vortex::array::{ArrayRef, VortexSessionExecute};
use vortex::dtype::DType;
use vortex::ipc::messages::{
    DecoderMessage, EncoderMessage, MessageDecoder, MessageEncoder, PollRead,
};

use crate::{Array, EncodedArray, atoms, request};

const MAX_BATCH_ROWS: usize = 1_000_000;
const MAX_MESSAGES_PER_CHUNK: usize = 4096;
const MAX_PREPARE_NODES: usize = 100_000;

struct VortexIpcDecoder {
    owner: LocalPid,
    state: Mutex<Option<Decoding>>,
}

#[rustler::resource_impl]
impl Resource for VortexIpcDecoder {}

struct Decoding {
    decoder: MessageDecoder,
    pending: BytesMut,
    /// Bytes of the current message the decoder has consumed without completing it.
    partial: usize,
    max_message_bytes: usize,
    dtype: Option<DType>,
}

#[rustler::nif]
fn vortex_ipc_decoder_open(env: Env<'_>, max_message_bytes: usize) -> Term<'_> {
    if !(16..=1 << 30).contains(&max_message_bytes) {
        return Err::<(), _>(atoms::resource_limit()).encode(env);
    }
    Ok::<_, Atom>(ResourceArc::new(VortexIpcDecoder {
        owner: env.pid(),
        state: Mutex::new(Some(Decoding {
            decoder: MessageDecoder::default(),
            pending: BytesMut::new(),
            partial: 0,
            max_message_bytes,
            dtype: None,
        })),
    }))
    .encode(env)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn vortex_ipc_decoder_feed<'a>(
    env: Env<'a>,
    handle: ResourceArc<VortexIpcDecoder>,
    data: Binary<'a>,
) -> Term<'a> {
    with_state(env.pid(), &handle, |state| state.feed(data.as_slice())).encode(env)
}

/// Ends the stream. A partial message, or a stream without its DType message, is truncated.
/// Returns an empty array carrying the stream dtype.
#[rustler::nif]
fn vortex_ipc_decoder_finish(env: Env<'_>, handle: ResourceArc<VortexIpcDecoder>) -> Term<'_> {
    finish(env.pid(), &handle).encode(env)
}

fn finish(owner: LocalPid, handle: &VortexIpcDecoder) -> Result<ResourceArc<Array>, Atom> {
    if handle.owner != owner {
        return Err(atoms::not_owner());
    }
    let state = handle
        .state
        .lock()
        .map_err(|_| atoms::internal())?
        .take()
        .ok_or_else(atoms::closed)?;
    if state.partial > 0 || !state.pending.is_empty() {
        return Err(atoms::invalid_format());
    }
    let dtype = state.dtype.ok_or_else(atoms::invalid_format)?;
    Ok(ResourceArc::new(Array::new(crate::arrow::combine(
        dtype,
        vec![],
    )?)))
}

fn with_state<T>(
    owner: LocalPid,
    handle: &VortexIpcDecoder,
    f: impl FnOnce(&mut Decoding) -> Result<T, Atom>,
) -> Result<T, Atom> {
    if handle.owner != owner {
        return Err(atoms::not_owner());
    }
    let mut slot = handle.state.lock().map_err(|_| atoms::internal())?;
    let mut state = slot.take().ok_or_else(atoms::closed)?;
    // A failed decoder is closed: its position in the stream is unknown.
    let result = f(&mut state);
    if result.is_ok() {
        *slot = Some(state);
    }
    result
}

impl Decoding {
    fn feed(&mut self, data: &[u8]) -> Result<Vec<EncodedArray>, Atom> {
        let session = &request::executor()?.session;
        self.pending.extend_from_slice(data);
        let mut batches = Vec::new();
        for _ in 0..MAX_MESSAGES_PER_CHUNK {
            let before = self.pending.len();
            let poll = catch_unwind(AssertUnwindSafe(|| {
                self.decoder.read_next(&mut self.pending)
            }))
            .map_err(|_| atoms::invalid_format())?
            .map_err(|_| atoms::invalid_format())?;
            self.partial += before - self.pending.len();
            match poll {
                PollRead::NeedMore(total) => {
                    // Reject an oversized declaration before buffering its bytes.
                    if total > self.max_message_bytes {
                        return Err(atoms::resource_limit());
                    }
                    if self.pending.len() > self.max_message_bytes {
                        return Err(atoms::resource_limit());
                    }
                    return Ok(batches);
                }
                PollRead::Some(message) => {
                    if self.partial > self.max_message_bytes.saturating_mul(2) {
                        return Err(atoms::resource_limit());
                    }
                    self.partial = 0;
                    if let Some(array) = self.message(message, session)? {
                        batches.push(EncodedArray::new(array));
                    }
                }
            }
        }
        // Too many messages in one chunk: the caller should feed smaller chunks.
        Err(atoms::resource_limit())
    }

    fn message(
        &mut self,
        message: DecoderMessage,
        session: &vortex::session::VortexSession,
    ) -> Result<Option<ArrayRef>, Atom> {
        match (message, &self.dtype) {
            (DecoderMessage::DType(flatbuffer), None) => {
                let dtype = catch_unwind(AssertUnwindSafe(|| {
                    DType::from_flatbuffer(flatbuffer, session)
                }))
                .map_err(|_| atoms::invalid_format())?
                .map_err(|_| atoms::invalid_format())?;
                self.dtype = Some(dtype);
                Ok(None)
            }
            (DecoderMessage::Array((parts, ctx, rows)), Some(dtype)) => {
                if rows > MAX_BATCH_ROWS {
                    return Err(atoms::resource_limit());
                }
                let array = catch_unwind(AssertUnwindSafe(|| {
                    parts.decode(dtype, rows, &ctx, session)
                }))
                .map_err(|_| atoms::invalid_format())?
                .map_err(|_| atoms::invalid_format())?;
                if array.dtype() != dtype || array.len() != rows {
                    return Err(atoms::schema_mismatch());
                }
                Ok(Some(array))
            }
            // A second DType message, an array before the dtype, or a buffer message.
            _ => Err(atoms::invalid_format()),
        }
    }
}

/// Encodes the stream's leading DType message from an array or a compiled scan plan.
#[rustler::nif]
fn vortex_ipc_encode_dtype(
    env: Env<'_>,
    array: Option<ResourceArc<Array>>,
    plan: Option<ResourceArc<crate::scan::Plan>>,
) -> Term<'_> {
    let dtype = match (&array, &plan) {
        (Some(array), None) => array.0.dtype().clone(),
        (None, Some(plan)) => plan.dtype().clone(),
        _ => return Err::<(), _>(atoms::invalid_expression()).encode(env),
    };
    encode_binary(env, EncoderMessage::DType(&dtype)).encode(env)
}

/// Encodes one Array message. Nodes without a serialized form (lazy expression results and
/// operational nodes such as slices) are executed first; every other node keeps its encoding.
/// The message leaves out the text and list elements that a slice shares with rows outside of it.
#[rustler::nif(schedule = "DirtyCpu")]
fn vortex_ipc_encode_array(env: Env<'_>, array: ResourceArc<Array>) -> Term<'_> {
    guarded(env, || {
        let executor = request::executor()?;
        let mut ctx = executor.session.create_execution_ctx();
        let mut budget = MAX_PREPARE_NODES;
        let array = prepare(&array.0, &executor.session, &mut ctx, &mut budget)?;
        encode_binary(env, EncoderMessage::Array(&array))
    })
}

fn encode_binary<'a>(env: Env<'a>, message: EncoderMessage) -> Result<Binary<'a>, Atom> {
    let executor = request::executor()?;
    let buffers = MessageEncoder::new(executor.session.clone())
        .encode(message)
        .map_err(|_| atoms::unsupported_type())?;
    let total: usize = buffers.iter().map(|buffer| buffer.len()).sum();
    let mut out = NewBinary::new(env, total);
    let dst = out.as_mut_slice();
    let mut offset = 0;
    for buffer in &buffers {
        let slice: &[u8] = buffer;
        dst[offset..offset + slice.len()].copy_from_slice(slice);
        offset += slice.len();
    }
    Ok(Binary::from(out))
}

/// Rewrites `array` so every node can be serialized, executing only the nodes that cannot.
/// Execution preserves logical values, so replacing a child is a physical rewrite.
fn prepare(
    array: &ArrayRef,
    session: &vortex::session::VortexSession,
    ctx: &mut vortex::array::ExecutionCtx,
    budget: &mut usize,
) -> Result<ArrayRef, Atom> {
    rewrite(array, session, ctx, budget).map(|(array, _)| array)
}

/// Returns the prepared array and whether it differs from the input.
fn rewrite(
    array: &ArrayRef,
    session: &vortex::session::VortexSession,
    ctx: &mut vortex::array::ExecutionCtx,
    budget: &mut usize,
) -> Result<(ArrayRef, bool), Atom> {
    use vortex::array::arrays::scalar_fn::AnyScalarFn;
    use vortex::array::session::ArraySessionExt;
    use vortex::encodings::pco::Pco;
    let canonical = |array: &ArrayRef, ctx: &mut vortex::array::ExecutionCtx| {
        crate::compact::compact(array.clone(), ctx).map_err(crate::local::read_error)
    };
    if *budget == 0 {
        return canonical(array, ctx).map(|array| (array, true));
    }
    *budget -= 1;
    let mut node = array.clone();
    let mut executed = false;
    for _ in 0..8 {
        // Only a whole `Pco` array has a serialized form, but a slice of one has the ID too.
        let serializable = !node.is::<AnyScalarFn>()
            && matches!(session.array_serialized_id(&node), Ok(Some(_)))
            && !(node.is::<Pco>() && session.array_serialize(&node).is_err());
        if serializable {
            break;
        }
        let next = node
            .clone()
            .execute::<ArrayRef>(ctx)
            .map_err(crate::local::read_error)?;
        if next.encoding_id() == node.encoding_id() {
            return canonical(&node, ctx).map(|array| (array, true));
        }
        executed = true;
        node = next;
    }
    if let Some(trimmed) = crate::compact::trim(&node, ctx).map_err(crate::local::read_error)? {
        executed = true;
        node = trimmed;
    }
    let slots = node.slots().to_vec();
    let mut changed = false;
    let mut prepared = vortex::array::ArraySlots::with_capacity(slots.len());
    for slot in slots {
        prepared.push(match slot {
            Some(child) => {
                let (ready, rewritten) = rewrite(&child, session, ctx, budget)?;
                changed |= rewritten;
                Some(ready)
            }
            None => None,
        });
    }
    if !changed {
        return Ok((node, executed));
    }
    // SAFETY: each replacement is the execution of the original child, so it represents the
    // same logical values; only the physical representation changes.
    unsafe { node.clone().with_slots(prepared) }
        .or_else(|_| canonical(&node, ctx))
        .map(|array| (array, true))
}
