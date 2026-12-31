use std::collections::HashMap;
use std::mem::MaybeUninit;

use arrow_buffer::i256;
use rustler::sys::{
    ERL_NIF_TERM, ErlNifBinary, ErlNifEnv, enif_get_double, enif_get_int64, enif_get_list_cell,
    enif_get_list_length, enif_get_map_size, enif_get_map_value, enif_get_uint64,
    enif_inspect_binary, enif_is_atom, enif_is_empty_list, enif_is_list, enif_is_map,
    enif_is_number,
};
use rustler::{Atom, Binary, Encoder, Env, NewBinary, Term};
use vortex::array::arrays::{
    BoolArray, ChunkedArray, DecimalArray, ExtensionArray, FixedSizeListArray, ListViewArray,
    PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex::array::builders::{ArrayBuilder, VarBinViewBuilder, builder_with_capacity_in};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray, match_each_decimal_value_type, match_each_native_ptype};
use vortex::buffer::{BitBufferMut, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex::dtype::extension::{ExtDType, ExtDTypeRef};
use vortex::dtype::half::f16;
use vortex::dtype::{
    BigCast, DType, DecimalDType, FieldNames, NativeDecimalType, NativePType, Nullability, PType,
};
use vortex::encodings::uuid::{Uuid, UuidMetadata};
use vortex::scalar::{DecimalValue, PValue, Scalar, ScalarValue};
use vortex::temporal::datetime::{
    AnyTemporal, Date, Duration, TemporalMetadata, Time, TimeUnit, Timestamp,
};

use crate::{atoms, calendar, engine};

pub const MAX_DEPTH: usize = 32;
/// The most fields of a struct that a caller declares, or that comes from Arrow.
pub const MAX_FIELDS: usize = 10_000;
const MAX_INPUT_ROWS: usize = 1_000_000;
pub const MAX_INPUT_BYTES: usize = 64 * 1024 * 1024;
const LIST_CHUNK_ROWS: usize = 65_536;
const INITIAL_CHUNK_CAP: usize = 64;

/// Cached raw immediate ERTS atom terms for single-cycle comparisons on hot decode loops.
#[derive(Clone, Copy)]
struct RawAtoms {
    nil: ERL_NIF_TERM,
    true_: ERL_NIF_TERM,
    false_: ERL_NIF_TERM,
    nan: ERL_NIF_TERM,
    inf: ERL_NIF_TERM,
    neg_inf: ERL_NIF_TERM,
}

impl RawAtoms {
    #[inline]
    fn get() -> Self {
        Self {
            nil: atoms::nil().as_c_arg(),
            true_: rustler::types::atom::true_().as_c_arg(),
            false_: rustler::types::atom::false_().as_c_arg(),
            nan: atoms::nan().as_c_arg(),
            inf: atoms::infinity().as_c_arg(),
            neg_inf: atoms::neg_infinity().as_c_arg(),
        }
    }
}

/// Lazily allocates a `BitBufferMut` only when a nullable column actually sees its first null.
/// For non-nullable columns, never allocates a validity bitmap.
struct LazyValidity {
    nullable: bool,
    bits: Option<BitBufferMut>,
    capacity: usize,
}

impl LazyValidity {
    #[inline]
    fn new(nullable: bool, capacity: usize) -> Self {
        Self {
            nullable,
            bits: None,
            capacity,
        }
    }

    #[inline(always)]
    fn push_valid(&mut self) {
        if let Some(bits) = &mut self.bits {
            bits.append_true();
        }
    }

    #[inline]
    fn push_null(&mut self, index: usize) -> Result<(), Atom> {
        if !self.nullable {
            return Err(atoms::schema_mismatch());
        }
        let bits = self.bits.get_or_insert_with(|| {
            let mut b = BitBufferMut::with_capacity(self.capacity);
            b.append_n(true, index);
            b
        });
        bits.append_false();
        Ok(())
    }

    /// Stands for a value that nothing reads: null where the type has nulls.
    #[inline]
    fn push_gap(&mut self, index: usize, gap: Gap) -> Result<(), Atom> {
        if self.nullable || gap == Gap::Null {
            self.push_null(index)
        } else {
            Ok(())
        }
    }

    #[inline]
    fn finish(self) -> Validity {
        if !self.nullable {
            Validity::NonNullable
        } else if let Some(bits) = self.bits {
            Validity::from_bit_buffer(bits.freeze(), Nullability::Nullable)
        } else {
            Validity::AllValid
        }
    }
}

/// A row without a value.
#[derive(Clone, Copy, PartialEq)]
enum Gap {
    /// A null, which the type must allow.
    Null,
    /// What a null struct or list has below it: a null if the type allows one, or else a zero.
    Below,
}

/// Gives back what a buffer that grew by doubling has left, when that is worth a copy.
fn frozen<T>(mut data: BufferMut<T>) -> vortex::buffer::Buffer<T> {
    if (data.capacity() - data.len()) * std::mem::size_of::<T>() >= 4096 {
        data.shrink_to_fit();
    }
    data.freeze()
}

/// A primitive value that converts to and from a BEAM number.
pub trait Number: NativePType {
    /// Decodes exactly: integers must fit and floats must not become infinite.
    fn from_term(term: Term) -> Result<Self, Atom>;
    fn to_term(self, env: Env<'_>) -> Term<'_>;
    /// Converts an epoch count, which only integers store.
    fn from_count(_count: i64) -> Option<Self> {
        None
    }
}

macro_rules! integers {
    ($wide:ty: $($rust:ty),+) => {$(
        impl Number for $rust {
            fn from_term(term: Term) -> Result<Self, Atom> {
                if !term.is_integer() {
                    return Err(atoms::schema_mismatch());
                }
                // Rustler's narrow integer decoders coerce from the NIF's machine-width types.
                // Decode into the full-width type before checking the declared bounds.
                term.decode::<$wide>()
                    .ok()
                    .and_then(|value| Self::try_from(value).ok())
                    .ok_or_else(atoms::overflow)
            }

            fn to_term(self, env: Env<'_>) -> Term<'_> {
                self.encode(env)
            }

            fn from_count(count: i64) -> Option<Self> {
                Self::try_from(count).ok()
            }
        }
    )+};
}

integers!(u64: u8, u16, u32, u64);
integers!(i64: i8, i16, i32, i64);

impl Number for f64 {
    fn from_term(term: Term) -> Result<Self, Atom> {
        if term.is_integer() {
            // Every integer of up to 53 bits is a float; larger ones may not be.
            return term
                .decode::<i64>()
                .ok()
                .filter(|value| value.unsigned_abs() <= 1 << f64::MANTISSA_DIGITS)
                .map(|value| value as Self)
                .ok_or_else(atoms::overflow);
        }
        special_float(term).map_err(|_| atoms::schema_mismatch())
    }

    fn to_term(self, env: Env<'_>) -> Term<'_> {
        encode_float(env, self)
    }
}

impl Number for f32 {
    fn from_term(term: Term) -> Result<Self, Atom> {
        let wide = f64::from_term(term)?;
        let narrowed = wide as Self;
        if wide.is_finite() && !narrowed.is_finite() {
            return Err(atoms::overflow());
        }
        Ok(narrowed)
    }

    fn to_term(self, env: Env<'_>) -> Term<'_> {
        encode_float(env, self.into())
    }
}

impl Number for f16 {
    fn from_term(term: Term) -> Result<Self, Atom> {
        let wide = f64::from_term(term)?;
        let narrowed = Self::from_f64(wide);
        if wide.is_finite() && !narrowed.is_finite() {
            return Err(atoms::overflow());
        }
        Ok(narrowed)
    }

    fn to_term(self, env: Env<'_>) -> Term<'_> {
        encode_float(env, self.to_f64())
    }
}

trait FloatFromF64: NativePType {
    fn from_f64_checked(wide: f64) -> Result<Self, Atom>;
    fn nan_val() -> Self;
    fn inf_val() -> Self;
    fn neg_inf_val() -> Self;
}

impl FloatFromF64 for f64 {
    #[inline(always)]
    fn from_f64_checked(wide: f64) -> Result<Self, Atom> {
        Ok(wide)
    }
    #[inline(always)]
    fn nan_val() -> Self {
        f64::NAN
    }
    #[inline(always)]
    fn inf_val() -> Self {
        f64::INFINITY
    }
    #[inline(always)]
    fn neg_inf_val() -> Self {
        f64::NEG_INFINITY
    }
}

impl FloatFromF64 for f32 {
    #[inline(always)]
    fn from_f64_checked(wide: f64) -> Result<Self, Atom> {
        let narrowed = wide as f32;
        if wide.is_finite() && !narrowed.is_finite() {
            return Err(atoms::overflow());
        }
        Ok(narrowed)
    }
    #[inline(always)]
    fn nan_val() -> Self {
        f32::NAN
    }
    #[inline(always)]
    fn inf_val() -> Self {
        f32::INFINITY
    }
    #[inline(always)]
    fn neg_inf_val() -> Self {
        f32::NEG_INFINITY
    }
}

impl FloatFromF64 for f16 {
    #[inline(always)]
    fn from_f64_checked(wide: f64) -> Result<Self, Atom> {
        let narrowed = f16::from_f64(wide);
        if wide.is_finite() && !narrowed.is_finite() {
            return Err(atoms::overflow());
        }
        Ok(narrowed)
    }
    #[inline(always)]
    fn nan_val() -> Self {
        f16::NAN
    }
    #[inline(always)]
    fn inf_val() -> Self {
        f16::INFINITY
    }
    #[inline(always)]
    fn neg_inf_val() -> Self {
        f16::NEG_INFINITY
    }
}

macro_rules! primitive_types {
    ($($tag:ident => $ptype:ident: $rust:ty),+ $(,)?) => {
        fn decode_primitive(tag: Atom, nullability: Nullability) -> Option<DType> {
            $(if tag == atoms::$tag() { return Some(DType::Primitive(PType::$ptype, nullability)); })+
            None
        }

        fn encode_primitive(ptype: PType) -> Atom {
            match ptype {
                $(PType::$ptype => atoms::$tag(),)+
            }
        }
    };
}

primitive_types!(
    u8 => U8: u8, u16 => U16: u16, u32 => U32: u32, u64 => U64: u64,
    i8 => I8: i8, i16 => I16: i16, i32 => I32: i32, i64 => I64: i64,
    f16 => F16: f16, f32 => F32: f32, f64 => F64: f64,
);

pub fn dtype(term: Term) -> Result<DType, Atom> {
    decode_dtype(term, 0)
}

fn decode_dtype(term: Term, depth: usize) -> Result<DType, Atom> {
    if depth >= MAX_DEPTH {
        return Err(atoms::resource_limit());
    }
    let required = Nullability::NonNullable;
    if let Ok(tag) = term.decode::<Atom>() {
        return if tag == atoms::null() {
            Ok(DType::Null)
        } else if tag == atoms::bool() {
            Ok(DType::Bool(required))
        } else if tag == atoms::utf8() {
            Ok(DType::Utf8(required))
        } else if tag == atoms::binary() {
            Ok(DType::Binary(required))
        } else if tag == atoms::uuid() {
            Ok(uuid_dtype())
        } else {
            decode_primitive(tag, required).ok_or_else(atoms::unsupported_type)
        };
    }

    if let Ok((tag, payload)) = term.decode::<(Atom, Term)>() {
        if tag == atoms::date() || tag == atoms::time() || tag == atoms::duration() {
            let unit = decode_unit(payload)?;
            let ext = if tag == atoms::date() {
                Date::try_new(unit, required).map(|dtype| dtype.erased())
            } else if tag == atoms::time() {
                Time::try_new(unit, required).map(|dtype| dtype.erased())
            } else {
                Duration::try_new(unit, required).map(|dtype| dtype.erased())
            };
            return ext
                .map(DType::Extension)
                .map_err(|_| atoms::schema_mismatch());
        }
        if tag == atoms::nullable() {
            return Ok(decode_dtype(payload, depth + 1)?.as_nullable());
        }
        if tag == atoms::list() {
            return Ok(DType::List(
                decode_dtype(payload, depth + 1)?.into(),
                required,
            ));
        }
        if tag == atoms::struct_() {
            let len = payload
                .list_length()
                .map_err(|_| atoms::schema_mismatch())?;
            if len > MAX_FIELDS {
                return Err(atoms::resource_limit());
            }
            let entries: Vec<(String, Term)> =
                payload.decode().map_err(|_| atoms::schema_mismatch())?;
            let mut names = std::collections::HashSet::with_capacity(len);
            let mut fields = Vec::with_capacity(len);
            for (name, child) in entries {
                if !names.insert(name.clone()) || name.len() > 4096 {
                    return Err(atoms::schema_mismatch());
                }
                fields.push((name, decode_dtype(child, depth + 1)?));
            }
            return Ok(DType::struct_(fields, required));
        }
    }

    if let Ok((tag, id, metadata, storage)) = term.decode::<(Atom, String, Term, Term)>()
        && tag == atoms::extension()
    {
        // Unknown logical types keep their ID and metadata bytes; values use the storage
        // dtype. IDs are interned process-wide, so their length is bounded.
        if id.is_empty() || id.len() > 256 || !id.is_ascii() {
            return Err(atoms::schema_mismatch());
        }
        let metadata = match metadata.decode::<Option<Binary>>() {
            Ok(Some(bytes)) if bytes.len() <= 4096 => bytes.as_slice().to_vec(),
            Ok(None) => Vec::new(),
            _ => return Err(atoms::schema_mismatch()),
        };
        let storage = decode_dtype(storage, depth + 1)?;
        if matches!(storage, DType::Extension(_)) {
            return Err(atoms::unsupported_type());
        }
        return extension_dtype(id, metadata, &storage);
    }

    if let Ok((tag, first, second)) = term.decode::<(Atom, Term, Term)>() {
        if tag == atoms::timestamp() {
            let unit = decode_unit(first)?;
            let zone: Option<String> = second.decode().map_err(|_| atoms::schema_mismatch())?;
            if zone.as_ref().is_some_and(|zone| zone.len() > 256) {
                return Err(atoms::resource_limit());
            }
            return Timestamp::try_new_with_tz(unit, zone.map(Into::into), required)
                .map(|dtype| DType::Extension(dtype.erased()))
                .map_err(|_| atoms::schema_mismatch());
        }
        if tag == atoms::decimal() {
            let precision = first
                .decode::<u64>()
                .ok()
                .and_then(|value| u8::try_from(value).ok())
                .ok_or_else(atoms::schema_mismatch)?;
            let scale = second
                .decode::<i64>()
                .ok()
                .and_then(|value| i8::try_from(value).ok())
                .ok_or_else(atoms::schema_mismatch)?;
            return DecimalDType::try_new(precision, scale)
                .map(|dtype| DType::Decimal(dtype, required))
                .map_err(|_| atoms::schema_mismatch());
        }
    }

    if let Ok((tag, child, width)) = term.decode::<(Atom, Term, u32)>()
        && tag == atoms::fixed_size_list()
        && width > 0
    {
        return Ok(DType::FixedSizeList(
            decode_dtype(child, depth + 1)?.into(),
            width,
            required,
        ));
    }

    Err(atoms::unsupported_type())
}

pub fn schema<'a>(env: Env<'a>, dtype: &DType, depth: usize) -> Term<'a> {
    if depth >= MAX_DEPTH {
        return atoms::unsupported_type().encode(env);
    }
    let base = match dtype {
        DType::Null => return atoms::null().encode(env),
        DType::Bool(_) => atoms::bool().encode(env),
        DType::Utf8(_) => atoms::utf8().encode(env),
        DType::Binary(_) => atoms::binary().encode(env),
        DType::Primitive(ptype, _) => encode_primitive(*ptype).encode(env),
        DType::Decimal(decimal, _) => {
            (atoms::decimal(), decimal.precision(), decimal.scale()).encode(env)
        }
        DType::Extension(ext) => match ext.metadata_opt::<AnyTemporal>() {
            Some(TemporalMetadata::Date(unit)) => (atoms::date(), encode_unit(*unit)).encode(env),
            Some(TemporalMetadata::Time(unit)) => (atoms::time(), encode_unit(*unit)).encode(env),
            Some(TemporalMetadata::Duration(unit)) => {
                (atoms::duration(), encode_unit(*unit)).encode(env)
            }
            Some(TemporalMetadata::Timestamp(unit, zone)) => {
                (atoms::timestamp(), encode_unit(*unit), zone.as_deref()).encode(env)
            }
            None if is_uuid(ext)
                && ext.serialize_metadata().is_ok_and(|bytes| bytes.is_empty()) =>
            {
                atoms::uuid().encode(env)
            }
            None => {
                let metadata = ext
                    .serialize_metadata()
                    .ok()
                    .filter(|bytes| bytes.len() <= 4096)
                    .map(|bytes| binary(env, &bytes));
                (
                    atoms::extension(),
                    ext.id().to_string(),
                    metadata,
                    schema(env, ext.storage_dtype(), depth + 1),
                )
                    .encode(env)
            }
        },
        DType::Struct(..) => {
            let fields: Vec<_> = engine::schema_fields(dtype)
                .into_iter()
                .flatten()
                .map(|(name, child)| (name, schema(env, &child, depth + 1)))
                .collect();
            (atoms::struct_(), fields).encode(env)
        }
        DType::List(child, _) => (atoms::list(), schema(env, child, depth + 1)).encode(env),
        DType::FixedSizeList(child, length, _) => (
            atoms::fixed_size_list(),
            schema(env, child, depth + 1),
            *length,
        )
            .encode(env),
        other => (atoms::unsupported_type(), other.to_string()).encode(env),
    };

    if dtype.is_nullable() {
        (atoms::nullable(), base).encode(env)
    } else {
        base
    }
}

fn special_float(term: Term) -> rustler::NifResult<f64> {
    if let Ok(tag) = term.decode::<Atom>() {
        if tag == atoms::nan() {
            return Ok(f64::NAN);
        }
        if tag == atoms::infinity() {
            return Ok(f64::INFINITY);
        }
        if tag == atoms::neg_infinity() {
            return Ok(f64::NEG_INFINITY);
        }
    }
    if term.is_float() {
        term.decode()
    } else {
        Err(rustler::Error::BadArg)
    }
}

/// The atom called `name`, unless there is none yet.
///
/// Before NIF 2.17, which needs OTP 26, the function for this only knows the characters of Latin-1.
/// Others are found through the external term format, which creates no atoms either.
fn existing_atom(env: Env, name: &str) -> Option<Atom> {
    if name.chars().all(|c| c <= '\u{ff}') {
        return Atom::existing_from_str(env, name).ok();
    }
    const VERSION: u8 = 131;
    const ATOM_UTF8_EXT: u8 = 118;
    let size = u16::try_from(name.len()).ok()?;
    let mut encoded = Vec::with_capacity(4 + name.len());
    encoded.extend([VERSION, ATOM_UTF8_EXT]);
    encoded.extend(size.to_be_bytes());
    encoded.extend(name.as_bytes());
    let (term, _) = env.binary_to_term(&encoded)?;
    Atom::from_term(term).ok()
}

pub fn binary<'a>(env: Env<'a>, data: &[u8]) -> Term<'a> {
    let mut buffer = NewBinary::new(env, data.len());
    buffer.as_mut_slice().copy_from_slice(data);
    buffer.into()
}

const UUID_BYTES: usize = 16;

/// How stored values are written as terms.
#[derive(Default)]
pub struct Style {
    /// UUIDs become text instead of their 16 bytes.
    pub uuid_text: bool,
    /// The atoms to use as map keys. Other names become strings.
    pub keys: HashMap<String, Atom>,
}

impl Style {
    pub fn key<'a>(&self, env: Env<'a>, name: &str) -> Term<'a> {
        match self.keys.get(name) {
            Some(atom) => atom.to_term(env),
            None => binary(env, name.as_bytes()),
        }
    }

    pub fn uuid<'a>(&self, env: Env<'a>, bytes: &[u8]) -> Term<'a> {
        match <&[u8; UUID_BYTES]>::try_from(bytes) {
            Ok(bytes) if self.uuid_text => binary(env, &uuid_text(bytes)),
            _ => binary(env, bytes),
        }
    }
}

/// The lowercase text of a UUID, such as `550e8400-e29b-41d4-a716-446655440000`.
fn uuid_text(bytes: &[u8; UUID_BYTES]) -> [u8; 36] {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = [b'-'; 36];
    let mut at = 0;
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            at += 1;
        }
        text[at] = DIGITS[usize::from(byte >> 4)];
        text[at + 1] = DIGITS[usize::from(byte & 15)];
        at += 2;
    }
    text
}

/// The UUID type without a declared version. Others keep their metadata as extension types.
fn uuid_dtype() -> DType {
    ExtDType::try_with_vtable(Uuid, UuidMetadata::default(), Nullability::NonNullable)
        .map(|dtype| DType::Extension(dtype.erased()))
        .unwrap_or(DType::Null)
}

pub fn is_uuid(ext: &ExtDTypeRef) -> bool {
    ext.id().as_ref() == "vortex.uuid"
}

fn parse_uuid_bytes(bytes: &[u8]) -> Result<[u8; UUID_BYTES], Atom> {
    if let Ok(uuid) = bytes.try_into() {
        return Ok(uuid);
    }
    if bytes.len() != 36 || [8, 13, 18, 23].iter().any(|&at| bytes[at] != b'-') {
        return Err(atoms::schema_mismatch());
    }
    let mut digits = bytes
        .iter()
        .enumerate()
        .filter(|(at, _)| ![8, 13, 18, 23].contains(at))
        .map(|(_, &byte)| (byte as char).to_digit(16));
    let mut uuid = [0; UUID_BYTES];
    for byte in &mut uuid {
        let (Some(Some(high)), Some(Some(low))) = (digits.next(), digits.next()) else {
            return Err(atoms::schema_mismatch());
        };
        *byte = (high * 16 + low) as u8;
    }
    Ok(uuid)
}

/// Reads a UUID from its 16 bytes or its text form.
fn uuid_input(term: Term) -> Result<[u8; UUID_BYTES], Atom> {
    let bytes: Binary = term.decode().map_err(|_| atoms::schema_mismatch())?;
    parse_uuid_bytes(bytes.as_slice())
}

#[inline(always)]
fn decode_uuid_raw(
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
) -> Result<Option<[u8; UUID_BYTES]>, Atom> {
    let mut bin = MaybeUninit::<ErlNifBinary>::uninit();
    if unsafe { enif_inspect_binary(raw_env, head, bin.as_mut_ptr()) } != 0 {
        let bin = unsafe { bin.assume_init() };
        let bytes = unsafe { std::slice::from_raw_parts(bin.data, bin.size) };
        return parse_uuid_bytes(bytes).map(Some);
    }
    if head == raw_atoms.nil {
        Ok(None)
    } else {
        Err(atoms::schema_mismatch())
    }
}

/// The text of a string, or of an atom other than a boolean.
fn text_input<T>(term: Term, read: impl FnOnce(&str) -> T) -> Result<T, Atom> {
    if term.is_atom() {
        return match term.atom_to_string() {
            Ok(name) if name != "true" && name != "false" => Ok(read(&name)),
            _ => Err(atoms::schema_mismatch()),
        };
    }
    let bytes: Binary = term.decode().map_err(|_| atoms::schema_mismatch())?;
    std::str::from_utf8(bytes.as_slice())
        .map(read)
        .map_err(|_| atoms::schema_mismatch())
}

pub fn scalar_input(term: Term, dtype: &DType, budget: &mut usize) -> Result<Scalar, Atom> {
    *budget = budget.checked_sub(16).ok_or_else(atoms::resource_limit)?;
    if term.as_c_arg() == atoms::nil().as_c_arg() {
        return if dtype.is_nullable() {
            Ok(Scalar::null(dtype.clone()))
        } else {
            Err(atoms::schema_mismatch())
        };
    }

    let mismatch = |_| atoms::schema_mismatch();
    let nullable = dtype.nullability();
    match dtype {
        DType::Bool(_) => Ok(Scalar::bool(term.decode().map_err(mismatch)?, nullable)),
        DType::Primitive(ptype, _) => match_each_native_ptype!(*ptype, |T| {
            T::from_term(term).map(|value| Scalar::primitive(value, nullable))
        }),
        DType::Decimal(decimal, _) => {
            let raw = if term.is_map() {
                calendar::decimal_input(term, decimal.scale())?
            } else {
                unscaled_input(term)?
            };
            Scalar::try_new(
                dtype.clone(),
                Some(ScalarValue::Decimal(DecimalValue::I256(raw.into()))),
            )
            .map_err(|_| atoms::overflow())
        }
        DType::Extension(ext) if is_uuid(ext) => {
            let values = uuid_input(term)?
                .map(|byte| Some(ScalarValue::Primitive(PValue::U8(byte))))
                .to_vec();
            Scalar::try_new(dtype.clone(), Some(ScalarValue::Tuple(values)))
                .map_err(|_| atoms::schema_mismatch())
        }
        DType::Extension(ext) => {
            if term.is_map()
                && let Some(metadata) = ext.metadata_opt::<AnyTemporal>()
                && let DType::Primitive(ptype, _) = ext.storage_dtype()
            {
                let value = calendar::temporal_input(term, &metadata)?;
                let storage = match_each_native_ptype!(*ptype, |T| {
                    T::from_count(value).map(|value| Scalar::primitive(value, nullable))
                });
                let storage = storage.ok_or_else(atoms::overflow)?;
                return Scalar::try_new(dtype.clone(), storage.value().cloned())
                    .map_err(|_| atoms::schema_mismatch());
            }
            let storage = scalar_input(term, ext.storage_dtype(), budget)?;
            Scalar::try_new(dtype.clone(), storage.value().cloned())
                .map_err(|_| atoms::schema_mismatch())
        }
        DType::Utf8(_) => text_input(term, |text| {
            *budget = budget
                .checked_sub(text.len())
                .ok_or_else(atoms::resource_limit)?;
            Ok(Scalar::utf8(text, nullable))
        })?,
        DType::Binary(_) => {
            let bytes: Binary = term.decode().map_err(mismatch)?;
            *budget = budget
                .checked_sub(bytes.len())
                .ok_or_else(atoms::resource_limit)?;
            Ok(Scalar::binary(
                ByteBuffer::copy_from(bytes.as_slice()),
                nullable,
            ))
        }
        DType::List(child, _) | DType::FixedSizeList(child, _, _) => {
            let len = term.list_length().map_err(mismatch)?;
            if len > *budget / 16 {
                return Err(atoms::resource_limit());
            }
            let children: Vec<Term> = term.decode().map_err(mismatch)?;
            let values = children
                .into_iter()
                .map(|value| {
                    scalar_input(value, child, budget).map(|scalar| scalar.value().cloned())
                })
                .collect::<Result<Vec<_>, _>>()?;
            Scalar::try_new(dtype.clone(), Some(ScalarValue::Tuple(values)))
                .map_err(|_| atoms::schema_mismatch())
        }
        DType::Struct(..) => {
            let mut values = Vec::new();
            for (field, child) in engine::schema_fields(dtype).into_iter().flatten() {
                let value = match term.map_get(field) {
                    Ok(value) => value,
                    Err(_) => existing_atom(term.get_env(), field)
                        .and_then(|key| term.map_get(key).ok())
                        .ok_or_else(atoms::schema_mismatch)?,
                };
                values.push(scalar_input(value, &child, budget)?.value().cloned());
            }
            if term.map_size().map_err(mismatch)? != values.len() {
                return Err(atoms::schema_mismatch());
            }
            Scalar::try_new(dtype.clone(), Some(ScalarValue::Tuple(values)))
                .map_err(|_| atoms::schema_mismatch())
        }
        _ => Err(atoms::unsupported_type()),
    }
}

// ============================================================================
// Target-decoder-first raw `enif_*` element decoders (shared by list & rows)
// ============================================================================

#[inline(always)]
fn decode_signed_raw<T: TryFrom<i64> + Number>(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
    temporal: Option<&TemporalMetadata>,
) -> Result<Option<T>, Atom> {
    let mut v: i64 = 0;
    if unsafe { enif_get_int64(raw_env, head, &mut v) } != 0 {
        return T::try_from(v).map(Some).map_err(|_| atoms::overflow());
    }
    decode_int_cold(env, raw_env, head, raw_atoms, temporal)
}

#[inline(always)]
fn decode_unsigned_raw<T: TryFrom<u64> + Number>(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
    temporal: Option<&TemporalMetadata>,
) -> Result<Option<T>, Atom> {
    let mut v: u64 = 0;
    if unsafe { enif_get_uint64(raw_env, head, &mut v) } != 0 {
        return T::try_from(v).map(Some).map_err(|_| atoms::overflow());
    }
    decode_int_cold(env, raw_env, head, raw_atoms, temporal)
}

#[cold]
#[inline(never)]
fn decode_int_cold<T: Number>(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
    temporal: Option<&TemporalMetadata>,
) -> Result<Option<T>, Atom> {
    if head == raw_atoms.nil {
        return Ok(None);
    }
    if let Some(metadata) = temporal
        && unsafe { enif_is_map(raw_env, head) } != 0
    {
        let count = calendar::temporal_input(unsafe { Term::new(env, head) }, metadata)?;
        return T::from_count(count).map(Some).ok_or_else(atoms::overflow);
    }
    let mut dummy: f64 = 0.0;
    if unsafe { enif_is_number(raw_env, head) } != 0
        && unsafe { enif_get_double(raw_env, head, &mut dummy) } == 0
    {
        Err(atoms::overflow())
    } else {
        Err(atoms::schema_mismatch())
    }
}

#[inline(always)]
fn decode_float_raw<T: FloatFromF64>(
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
) -> Result<Option<T>, Atom> {
    let mut v: f64 = 0.0;
    if unsafe { enif_get_double(raw_env, head, &mut v) } != 0 {
        return T::from_f64_checked(v).map(Some);
    }
    decode_float_cold(raw_env, head, raw_atoms)
}

#[cold]
#[inline(never)]
fn decode_float_cold<T: FloatFromF64>(
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
) -> Result<Option<T>, Atom> {
    if head == raw_atoms.nil {
        return Ok(None);
    }
    let mut iv: i64 = 0;
    if unsafe { enif_get_int64(raw_env, head, &mut iv) } != 0 {
        if iv.unsigned_abs() <= (1u64 << f64::MANTISSA_DIGITS) {
            return T::from_f64_checked(iv as f64).map(Some);
        }
        return Err(atoms::overflow());
    }
    if head == raw_atoms.nan {
        return Ok(Some(T::nan_val()));
    }
    if head == raw_atoms.inf {
        return Ok(Some(T::inf_val()));
    }
    if head == raw_atoms.neg_inf {
        return Ok(Some(T::neg_inf_val()));
    }
    if unsafe { enif_is_number(raw_env, head) } != 0 {
        return Err(atoms::overflow());
    }
    Err(atoms::schema_mismatch())
}

#[inline(always)]
fn decode_bool_raw(head: ERL_NIF_TERM, raw_atoms: &RawAtoms) -> Result<Option<bool>, Atom> {
    if head == raw_atoms.true_ {
        Ok(Some(true))
    } else if head == raw_atoms.false_ {
        Ok(Some(false))
    } else if head == raw_atoms.nil {
        Ok(None)
    } else {
        Err(atoms::schema_mismatch())
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn decode_varbin_raw(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
    text: bool,
    nullable: bool,
    payload: &mut usize,
    builder: &mut VarBinViewBuilder,
) -> Result<(), Atom> {
    let mut bin = MaybeUninit::<ErlNifBinary>::uninit();
    if unsafe { enif_inspect_binary(raw_env, head, bin.as_mut_ptr()) } != 0 {
        let bin = unsafe { bin.assume_init() };
        let bytes = unsafe { std::slice::from_raw_parts(bin.data, bin.size) };
        if text && std::str::from_utf8(bytes).is_err() {
            return Err(atoms::schema_mismatch());
        }
        *payload += bytes.len();
        if *payload > MAX_INPUT_BYTES {
            return Err(atoms::resource_limit());
        }
        builder.append_value(bytes);
        return Ok(());
    }
    decode_varbin_cold(
        env, raw_env, head, raw_atoms, text, nullable, payload, builder,
    )
}

#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn decode_varbin_cold(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
    text: bool,
    nullable: bool,
    payload: &mut usize,
    builder: &mut VarBinViewBuilder,
) -> Result<(), Atom> {
    if head == raw_atoms.nil {
        if nullable {
            builder.append_null();
            return Ok(());
        }
        return Err(atoms::schema_mismatch());
    }
    if text && unsafe { enif_is_atom(raw_env, head) } != 0 {
        if head == raw_atoms.true_ || head == raw_atoms.false_ {
            return Err(atoms::schema_mismatch());
        }
        let term = unsafe { Term::new(env, head) };
        let name = term
            .atom_to_string()
            .map_err(|_| atoms::schema_mismatch())?;
        let bytes = name.as_bytes();
        *payload += bytes.len();
        if *payload > MAX_INPUT_BYTES {
            return Err(atoms::resource_limit());
        }
        builder.append_value(bytes);
        return Ok(());
    }
    Err(atoms::schema_mismatch())
}

#[inline(always)]
fn decode_decimal_raw<D: NativeDecimalType>(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
    scale: i8,
    min_bound: D,
    max_bound: D,
) -> Result<Option<D>, Atom> {
    let mut v: i64 = 0;
    if unsafe { enif_get_int64(raw_env, head, &mut v) } != 0 {
        let val = <D as BigCast>::from(v).ok_or_else(atoms::overflow)?;
        if val < min_bound || val > max_bound {
            return Err(atoms::overflow());
        }
        return Ok(Some(val));
    }
    decode_decimal_cold(env, raw_env, head, raw_atoms, scale, min_bound, max_bound)
}

#[cold]
#[inline(never)]
fn decode_decimal_cold<D: NativeDecimalType>(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    head: ERL_NIF_TERM,
    raw_atoms: &RawAtoms,
    scale: i8,
    min_bound: D,
    max_bound: D,
) -> Result<Option<D>, Atom> {
    if head == raw_atoms.nil {
        return Ok(None);
    }
    let term = unsafe { Term::new(env, head) };
    let raw: vortex::dtype::i256 = if unsafe { enif_is_map(raw_env, head) } != 0 {
        calendar::decimal_input(term, scale)?.into()
    } else {
        unscaled_input(term)?.into()
    };
    let val = <D as BigCast>::from(raw).ok_or_else(atoms::overflow)?;
    if val < min_bound || val > max_bound {
        return Err(atoms::overflow());
    }
    Ok(Some(val))
}

// ============================================================================
// Column list input (`vector_input`)
// ============================================================================

#[inline]
fn finish_chunks(mut chunks: Vec<ArrayRef>, dtype: &DType) -> Result<ArrayRef, (Atom, usize)> {
    if chunks.len() == 1 {
        Ok(chunks.pop().unwrap())
    } else {
        ChunkedArray::try_new(chunks, dtype.clone())
            .map(IntoArray::into_array)
            .map_err(|_| (atoms::schema_mismatch(), 0))
    }
}

pub fn vector_input(
    values: Term,
    dtype: &DType,
    budget: &mut usize,
) -> Result<ArrayRef, (Atom, usize)> {
    let env = values.get_env();
    let raw_env = env.as_c_arg();
    let list = values.as_c_arg();

    if unsafe { enif_is_list(raw_env, list) } == 0 {
        return Err((atoms::schema_mismatch(), 0));
    }

    let raw_atoms = RawAtoms::get();
    let nullability = dtype.nullability();

    match dtype {
        DType::Primitive(ptype, _) => {
            let max_rows_allowed = (*budget / 16).min(MAX_INPUT_ROWS);
            let (chunks, total_rows) = primitive_input_chunked(
                env,
                list,
                *ptype,
                nullability,
                max_rows_allowed,
                &raw_atoms,
                None,
            )?;
            *budget -= total_rows * 16;
            finish_chunks(chunks, dtype)
        }
        DType::Bool(_) => {
            let max_rows_allowed = (*budget / 16).min(MAX_INPUT_ROWS);
            let (chunks, total_rows) =
                decode_bool_chunked(raw_env, list, nullability, max_rows_allowed, &raw_atoms)?;
            *budget -= total_rows * 16;
            finish_chunks(chunks, dtype)
        }
        DType::Decimal(decimal, _) => {
            let max_rows_allowed = (*budget / 16).min(MAX_INPUT_ROWS);
            let (chunks, total_rows) =
                match_each_decimal_value_type!(decimal.canonical_values_type(), |D| {
                    decode_decimal_chunked::<D>(
                        env,
                        raw_env,
                        list,
                        *decimal,
                        nullability,
                        max_rows_allowed,
                        &raw_atoms,
                    )?
                });
            *budget -= total_rows * 16;
            finish_chunks(chunks, dtype)
        }
        DType::Extension(ext)
            if ext.metadata_opt::<AnyTemporal>().is_some()
                && matches!(ext.storage_dtype(), DType::Primitive(..)) =>
        {
            let max_rows_allowed = (*budget / 16).min(MAX_INPUT_ROWS);
            let metadata = ext.metadata_opt::<AnyTemporal>();
            let ptype = ext.storage_dtype().as_ptype();
            let (storage_chunks, total_rows) = primitive_input_chunked(
                env,
                list,
                ptype,
                nullability,
                max_rows_allowed,
                &raw_atoms,
                metadata.as_ref(),
            )?;
            *budget -= total_rows * 16;
            let chunks = storage_chunks
                .into_iter()
                .map(|storage| {
                    ExtensionArray::try_new(ext.clone(), storage)
                        .map(IntoArray::into_array)
                        .map_err(|_| (atoms::schema_mismatch(), 0))
                })
                .collect::<Result<Vec<_>, _>>()?;
            finish_chunks(chunks, dtype)
        }
        DType::Extension(ext) if is_uuid(ext) => {
            let max_rows_allowed = (*budget / 16).min(MAX_INPUT_ROWS);
            let (chunks, total_rows) = decode_uuid_chunked(
                raw_env,
                list,
                ext,
                nullability,
                max_rows_allowed,
                &raw_atoms,
            )?;
            *budget -= total_rows * 16;
            finish_chunks(chunks, dtype)
        }
        DType::Utf8(_) | DType::Binary(_) => {
            decode_varbin_chunked(env, raw_env, list, dtype, &raw_atoms, budget)
        }
        _ => {
            let mut raw_len: u32 = 0;
            if unsafe { enif_get_list_length(raw_env, list, &mut raw_len) } == 0 {
                return Err((atoms::schema_mismatch(), 0));
            }
            let len = raw_len as usize;
            let row_cost = len
                .checked_mul(16)
                .ok_or_else(|| (atoms::resource_limit(), 0))?;
            if len > MAX_INPUT_ROWS || row_cost > *budget {
                return Err((atoms::resource_limit(), 0));
            }
            let mut builder = ColBuilder::new(env, dtype, len);
            let mut list = list;
            let mut head: ERL_NIF_TERM = 0;
            for index in 0..len {
                let ok = unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) };
                debug_assert_ne!(ok, 0);
                builder
                    .push_charged(env, raw_env, head, &raw_atoms, index, budget)
                    .map_err(|code| (code, index))?;
            }
            builder.finish().map_err(|code| (code, 0))
        }
    }
}

/// Decodes a primitive list in a single pass over the BEAM cons cells into chunks of up to
/// `LIST_CHUNK_ROWS` rows, avoiding `enif_get_list_length` and keeping buffers L2-resident.
fn decode_primitive_chunked<T: NativePType>(
    raw_env: *mut ErlNifEnv,
    mut list: ERL_NIF_TERM,
    nullability: Nullability,
    max_rows_allowed: usize,
    mut decode_elem: impl FnMut(ERL_NIF_TERM) -> Result<Option<T>, Atom>,
) -> Result<(Vec<ArrayRef>, usize), (Atom, usize)> {
    let nullable = nullability.is_nullable();
    if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
        let valid = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        return Ok((
            vec![
                PrimitiveArray::new(BufferMut::<T>::with_capacity(0).freeze(), valid).into_array(),
            ],
            0,
        ));
    }

    let mut chunks: Vec<ArrayRef> = Vec::new();
    let mut total_rows = 0usize;
    let mut head: ERL_NIF_TERM = 0;

    loop {
        if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
            break;
        }
        if unsafe { enif_is_list(raw_env, list) } == 0 {
            return Err((atoms::schema_mismatch(), total_rows));
        }
        let remaining = max_rows_allowed - total_rows;
        if remaining == 0 {
            return Err((atoms::resource_limit(), 0));
        }

        let chunk_cap = remaining.min(LIST_CHUNK_ROWS);
        let chunk_base = total_rows;

        let chunk = if chunks.is_empty() {
            let init_cap = INITIAL_CHUNK_CAP.min(chunk_cap);
            let mut data = BufferMut::<T>::with_capacity(init_cap);
            let mut chunk_len = 0usize;
            if !nullable {
                while chunk_len < chunk_cap {
                    if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                        if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                            return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                        }
                        break;
                    }
                    match decode_elem(head) {
                        Ok(Some(val)) => data.push(val),
                        Ok(None) => return Err((atoms::schema_mismatch(), chunk_base + chunk_len)),
                        Err(code) => return Err((code, chunk_base + chunk_len)),
                    }
                    chunk_len += 1;
                }
                if (data.capacity() - chunk_len) * std::mem::size_of::<T>() >= 4096 {
                    data.shrink_to_fit();
                }
                total_rows += chunk_len;
                PrimitiveArray::new(data.freeze(), Validity::NonNullable).into_array()
            } else {
                let mut valid = LazyValidity::new(true, init_cap);
                while chunk_len < chunk_cap {
                    if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                        if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                            return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                        }
                        break;
                    }
                    match decode_elem(head) {
                        Ok(Some(val)) => {
                            data.push(val);
                            valid.push_valid();
                        }
                        Ok(None) => {
                            data.push(T::default());
                            valid
                                .push_null(chunk_len)
                                .map_err(|code| (code, chunk_base + chunk_len))?;
                        }
                        Err(code) => return Err((code, chunk_base + chunk_len)),
                    }
                    chunk_len += 1;
                }
                if (data.capacity() - chunk_len) * std::mem::size_of::<T>() >= 4096 {
                    data.shrink_to_fit();
                }
                total_rows += chunk_len;
                PrimitiveArray::new(data.freeze(), valid.finish()).into_array()
            }
        } else {
            let mut data = BufferMut::<T>::with_capacity(chunk_cap);
            let mut chunk_len = 0usize;
            if !nullable {
                let out = &mut data.spare_capacity_mut()[..chunk_cap];
                for slot in out.iter_mut() {
                    if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                        if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                            return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                        }
                        break;
                    }
                    match decode_elem(head) {
                        Ok(Some(val)) => {
                            slot.write(val);
                        }
                        Ok(None) => return Err((atoms::schema_mismatch(), chunk_base + chunk_len)),
                        Err(code) => return Err((code, chunk_base + chunk_len)),
                    }
                    chunk_len += 1;
                }
                // SAFETY: every slot in `0..chunk_len` was initialized above.
                unsafe { data.set_len(chunk_len) };
                if chunk_len < chunk_cap {
                    data.shrink_to_fit();
                }
                total_rows += chunk_len;
                PrimitiveArray::new(data.freeze(), Validity::NonNullable).into_array()
            } else {
                let mut valid = LazyValidity::new(true, chunk_cap);
                let out = &mut data.spare_capacity_mut()[..chunk_cap];
                for slot in out.iter_mut() {
                    if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                        if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                            return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                        }
                        break;
                    }
                    match decode_elem(head) {
                        Ok(Some(val)) => {
                            slot.write(val);
                            valid.push_valid();
                        }
                        Ok(None) => {
                            slot.write(T::default());
                            valid
                                .push_null(chunk_len)
                                .map_err(|code| (code, chunk_base + chunk_len))?;
                        }
                        Err(code) => return Err((code, chunk_base + chunk_len)),
                    }
                    chunk_len += 1;
                }
                // SAFETY: every slot in `0..chunk_len` was initialized above.
                unsafe { data.set_len(chunk_len) };
                if chunk_len < chunk_cap {
                    data.shrink_to_fit();
                }
                total_rows += chunk_len;
                PrimitiveArray::new(data.freeze(), valid.finish()).into_array()
            }
        };

        chunks.push(chunk);
    }

    Ok((chunks, total_rows))
}

fn primitive_input_chunked(
    env: Env<'_>,
    list: ERL_NIF_TERM,
    ptype: PType,
    nullability: Nullability,
    max_rows_allowed: usize,
    raw_atoms: &RawAtoms,
    temporal: Option<&TemporalMetadata>,
) -> Result<(Vec<ArrayRef>, usize), (Atom, usize)> {
    let raw_env = env.as_c_arg();
    match ptype {
        PType::I8 => {
            decode_primitive_chunked::<i8>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_signed_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::I16 => {
            decode_primitive_chunked::<i16>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_signed_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::I32 => {
            decode_primitive_chunked::<i32>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_signed_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::I64 => {
            decode_primitive_chunked::<i64>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_signed_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::U8 => {
            decode_primitive_chunked::<u8>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_unsigned_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::U16 => {
            decode_primitive_chunked::<u16>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_unsigned_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::U32 => {
            decode_primitive_chunked::<u32>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_unsigned_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::U64 => {
            decode_primitive_chunked::<u64>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_unsigned_raw(env, raw_env, h, raw_atoms, temporal)
            })
        }
        PType::F16 => {
            decode_primitive_chunked::<f16>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_float_raw(raw_env, h, raw_atoms)
            })
        }
        PType::F32 => {
            decode_primitive_chunked::<f32>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_float_raw(raw_env, h, raw_atoms)
            })
        }
        PType::F64 => {
            decode_primitive_chunked::<f64>(raw_env, list, nullability, max_rows_allowed, |h| {
                decode_float_raw(raw_env, h, raw_atoms)
            })
        }
    }
}

fn decode_bool_chunked(
    raw_env: *mut ErlNifEnv,
    mut list: ERL_NIF_TERM,
    nullability: Nullability,
    max_rows_allowed: usize,
    raw_atoms: &RawAtoms,
) -> Result<(Vec<ArrayRef>, usize), (Atom, usize)> {
    let nullable = nullability.is_nullable();
    if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
        let valid = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        return Ok((
            vec![BoolArray::new(BitBufferMut::with_capacity(0).freeze(), valid).into_array()],
            0,
        ));
    }

    let mut chunks: Vec<ArrayRef> = Vec::new();
    let mut total_rows = 0usize;
    let mut head: ERL_NIF_TERM = 0;

    loop {
        if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
            break;
        }
        if unsafe { enif_is_list(raw_env, list) } == 0 {
            return Err((atoms::schema_mismatch(), total_rows));
        }
        let remaining = max_rows_allowed - total_rows;
        if remaining == 0 {
            return Err((atoms::resource_limit(), 0));
        }

        let chunk_cap = remaining.min(LIST_CHUNK_ROWS);
        let init_cap = if chunks.is_empty() {
            INITIAL_CHUNK_CAP.min(chunk_cap)
        } else {
            1024.min(chunk_cap)
        };
        let chunk_base = total_rows;
        let mut data = BitBufferMut::with_capacity(init_cap);
        let mut valid = LazyValidity::new(nullable, init_cap);
        let mut chunk_len = 0usize;

        while chunk_len < chunk_cap {
            if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                    return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                }
                break;
            }
            match decode_bool_raw(head, raw_atoms) {
                Ok(Some(val)) => {
                    data.append(val);
                    valid.push_valid();
                }
                Ok(None) => {
                    valid
                        .push_null(chunk_len)
                        .map_err(|code| (code, chunk_base + chunk_len))?;
                    data.append_false();
                }
                Err(code) => return Err((code, chunk_base + chunk_len)),
            }
            chunk_len += 1;
        }

        total_rows += chunk_len;
        chunks.push(BoolArray::new(data.freeze(), valid.finish()).into_array());
    }

    Ok((chunks, total_rows))
}

fn decode_decimal_chunked<D: NativeDecimalType>(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    mut list: ERL_NIF_TERM,
    decimal: DecimalDType,
    nullability: Nullability,
    max_rows_allowed: usize,
    raw_atoms: &RawAtoms,
) -> Result<(Vec<ArrayRef>, usize), (Atom, usize)> {
    let nullable = nullability.is_nullable();
    if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
        let valid = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        // SAFETY: `D` is `decimal.canonical_values_type()` and the empty buffer matches `valid`.
        let empty = unsafe {
            DecimalArray::new_unchecked::<D>(
                BufferMut::<D>::with_capacity(0).freeze(),
                decimal,
                valid,
            )
        }
        .into_array();
        return Ok((vec![empty], 0));
    }

    let scale = decimal.scale();
    let precision = usize::from(decimal.precision());
    let min_bound = D::MIN_BY_PRECISION[precision];
    let max_bound = D::MAX_BY_PRECISION[precision];
    let mut chunks: Vec<ArrayRef> = Vec::new();
    let mut total_rows = 0usize;
    let mut head: ERL_NIF_TERM = 0;

    loop {
        if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
            break;
        }
        if unsafe { enif_is_list(raw_env, list) } == 0 {
            return Err((atoms::schema_mismatch(), total_rows));
        }
        let remaining = max_rows_allowed - total_rows;
        if remaining == 0 {
            return Err((atoms::resource_limit(), 0));
        }

        let chunk_cap = remaining.min(LIST_CHUNK_ROWS);
        let chunk_base = total_rows;

        let chunk = if chunks.is_empty() {
            let init_cap = INITIAL_CHUNK_CAP.min(chunk_cap);
            let mut data = BufferMut::<D>::with_capacity(init_cap);
            let mut valid = LazyValidity::new(nullable, init_cap);
            let mut chunk_len = 0usize;
            while chunk_len < chunk_cap {
                if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                    if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                        return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                    }
                    break;
                }
                match decode_decimal_raw::<D>(
                    env, raw_env, head, raw_atoms, scale, min_bound, max_bound,
                ) {
                    Ok(Some(val)) => {
                        data.push(val);
                        valid.push_valid();
                    }
                    Ok(None) => {
                        data.push(D::default());
                        valid
                            .push_null(chunk_len)
                            .map_err(|code| (code, chunk_base + chunk_len))?;
                    }
                    Err(code) => return Err((code, chunk_base + chunk_len)),
                }
                chunk_len += 1;
            }
            if (data.capacity() - chunk_len) * std::mem::size_of::<D>() >= 4096 {
                data.shrink_to_fit();
            }
            total_rows += chunk_len;
            // SAFETY: `D` is `decimal.canonical_values_type()`, all valid values were checked
            // against `min_bound..=max_bound`, and `valid` matches `chunk_len`.
            unsafe { DecimalArray::new_unchecked::<D>(data.freeze(), decimal, valid.finish()) }
                .into_array()
        } else {
            let mut data = BufferMut::<D>::with_capacity(chunk_cap);
            let mut valid = LazyValidity::new(nullable, chunk_cap);
            let mut chunk_len = 0usize;
            let out = &mut data.spare_capacity_mut()[..chunk_cap];
            for slot in out.iter_mut() {
                if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                    if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                        return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                    }
                    break;
                }
                match decode_decimal_raw::<D>(
                    env, raw_env, head, raw_atoms, scale, min_bound, max_bound,
                ) {
                    Ok(Some(val)) => {
                        slot.write(val);
                        valid.push_valid();
                    }
                    Ok(None) => {
                        slot.write(D::default());
                        valid
                            .push_null(chunk_len)
                            .map_err(|code| (code, chunk_base + chunk_len))?;
                    }
                    Err(code) => return Err((code, chunk_base + chunk_len)),
                }
                chunk_len += 1;
            }
            // SAFETY: every slot in `0..chunk_len` was initialized above.
            unsafe { data.set_len(chunk_len) };
            if chunk_len < chunk_cap {
                data.shrink_to_fit();
            }
            total_rows += chunk_len;
            // SAFETY: `D` is `decimal.canonical_values_type()`, all valid values were checked
            // against `min_bound..=max_bound`, and `valid` matches `chunk_len`.
            unsafe { DecimalArray::new_unchecked::<D>(data.freeze(), decimal, valid.finish()) }
                .into_array()
        };

        chunks.push(chunk);
    }

    Ok((chunks, total_rows))
}

fn decode_uuid_chunked(
    raw_env: *mut ErlNifEnv,
    mut list: ERL_NIF_TERM,
    ext: &ExtDTypeRef,
    nullability: Nullability,
    max_rows_allowed: usize,
    raw_atoms: &RawAtoms,
) -> Result<(Vec<ArrayRef>, usize), (Atom, usize)> {
    let nullable = nullability.is_nullable();
    if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
        let valid = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        let bytes = PrimitiveArray::new(
            BufferMut::<u8>::with_capacity(0).freeze(),
            Validity::NonNullable,
        )
        .into_array();
        let empty = FixedSizeListArray::try_new(bytes, UUID_BYTES as u32, valid, 0)
            .and_then(|storage| ExtensionArray::try_new(ext.clone(), storage.into_array()))
            .map(IntoArray::into_array)
            .map_err(|_| (atoms::schema_mismatch(), 0))?;
        return Ok((vec![empty], 0));
    }

    let mut chunks: Vec<ArrayRef> = Vec::new();
    let mut total_rows = 0usize;
    let mut head: ERL_NIF_TERM = 0;

    loop {
        if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
            break;
        }
        if unsafe { enif_is_list(raw_env, list) } == 0 {
            return Err((atoms::schema_mismatch(), total_rows));
        }
        let remaining = max_rows_allowed - total_rows;
        if remaining == 0 {
            return Err((atoms::resource_limit(), 0));
        }

        let chunk_cap = remaining.min(LIST_CHUNK_ROWS);
        let init_cap = if chunks.is_empty() {
            INITIAL_CHUNK_CAP.min(chunk_cap)
        } else {
            chunk_cap
        };
        let chunk_base = total_rows;
        let mut data = BufferMut::<u8>::with_capacity(init_cap * UUID_BYTES);
        let mut valid = LazyValidity::new(nullable, init_cap);
        let mut chunk_len = 0usize;

        while chunk_len < chunk_cap {
            if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                    return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                }
                break;
            }
            match decode_uuid_raw(raw_env, head, raw_atoms) {
                Ok(Some(uuid)) => {
                    data.extend_from_slice(&uuid);
                    valid.push_valid();
                }
                Ok(None) => {
                    valid
                        .push_null(chunk_len)
                        .map_err(|code| (code, chunk_base + chunk_len))?;
                    data.extend_from_slice(&[0u8; UUID_BYTES]);
                }
                Err(code) => return Err((code, chunk_base + chunk_len)),
            }
            chunk_len += 1;
        }

        if data.capacity() - chunk_len * UUID_BYTES >= 4096 {
            data.shrink_to_fit();
        }
        total_rows += chunk_len;
        let bytes = PrimitiveArray::new(data.freeze(), Validity::NonNullable).into_array();
        let chunk =
            FixedSizeListArray::try_new(bytes, UUID_BYTES as u32, valid.finish(), chunk_len)
                .and_then(|storage| ExtensionArray::try_new(ext.clone(), storage.into_array()))
                .map(IntoArray::into_array)
                .map_err(|_| (atoms::schema_mismatch(), 0))?;
        chunks.push(chunk);
    }

    Ok((chunks, total_rows))
}

fn decode_varbin_chunked(
    env: Env<'_>,
    raw_env: *mut ErlNifEnv,
    mut list: ERL_NIF_TERM,
    dtype: &DType,
    raw_atoms: &RawAtoms,
    budget: &mut usize,
) -> Result<ArrayRef, (Atom, usize)> {
    if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
        let mut builder = VarBinViewBuilder::with_capacity_in(
            dtype.clone(),
            0,
            BufferAllocatorRef::statically_allocated().clone(),
        );
        return Ok(builder.finish_into_varbinview().into_array());
    }

    let text = matches!(dtype, DType::Utf8(_));
    let nullable = dtype.is_nullable();
    let max_rows_allowed = (*budget / 16).min(MAX_INPUT_ROWS);
    let mut chunks: Vec<ArrayRef> = Vec::new();
    let mut total_rows = 0usize;
    let mut payload = 0usize;
    let mut head: ERL_NIF_TERM = 0;

    loop {
        if unsafe { enif_is_empty_list(raw_env, list) } != 0 {
            break;
        }
        if unsafe { enif_is_list(raw_env, list) } == 0 {
            return Err((atoms::schema_mismatch(), total_rows));
        }
        let remaining = max_rows_allowed - total_rows;
        if remaining == 0 {
            return Err((atoms::resource_limit(), 0));
        }

        let chunk_cap = remaining.min(LIST_CHUNK_ROWS);
        let init_cap = if chunks.is_empty() {
            INITIAL_CHUNK_CAP.min(chunk_cap)
        } else {
            1024.min(chunk_cap)
        };
        let chunk_base = total_rows;
        let mut builder = VarBinViewBuilder::with_capacity_in(
            dtype.clone(),
            init_cap,
            BufferAllocatorRef::statically_allocated().clone(),
        );
        let mut chunk_len = 0usize;

        while chunk_len < chunk_cap {
            if unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } == 0 {
                if unsafe { enif_is_empty_list(raw_env, list) } == 0 {
                    return Err((atoms::schema_mismatch(), chunk_base + chunk_len));
                }
                break;
            }
            decode_varbin_raw(
                env,
                raw_env,
                head,
                raw_atoms,
                text,
                nullable,
                &mut payload,
                &mut builder,
            )
            .map_err(|code| (code, chunk_base + chunk_len))?;
            chunk_len += 1;
        }

        total_rows += chunk_len;
        if (total_rows * 16).saturating_add(payload) > *budget {
            return Err((atoms::resource_limit(), 0));
        }
        chunks.push(builder.finish_into_varbinview().into_array());
    }

    let total_cost = (total_rows * 16)
        .checked_add(payload)
        .ok_or_else(|| (atoms::resource_limit(), 0))?;
    *budget = budget
        .checked_sub(total_cost)
        .ok_or_else(|| (atoms::resource_limit(), 0))?;
    finish_chunks(chunks, dtype)
}

// ============================================================================
// Single-pass row-of-maps input (`rows_input`, wired by Wave 2's `array_from_rows`)
// ============================================================================

#[allow(dead_code)]
struct DecimalColData<D: NativeDecimalType> {
    data: BufferMut<D>,
    valid: LazyValidity,
    decimal: DecimalDType,
    min_bound: D,
    max_bound: D,
}

#[allow(dead_code)]
impl<D: NativeDecimalType> DecimalColData<D> {
    fn new(decimal: DecimalDType, nullable: bool, capacity: usize) -> Self {
        let precision = usize::from(decimal.precision());
        Self {
            data: BufferMut::<D>::with_capacity(capacity),
            valid: LazyValidity::new(nullable, capacity),
            decimal,
            min_bound: D::MIN_BY_PRECISION[precision],
            max_bound: D::MAX_BY_PRECISION[precision],
        }
    }

    #[inline]
    fn push_term(
        &mut self,
        env: Env<'_>,
        raw_env: *mut ErlNifEnv,
        term: ERL_NIF_TERM,
        raw_atoms: &RawAtoms,
        row_idx: usize,
    ) -> Result<(), Atom> {
        match decode_decimal_raw::<D>(
            env,
            raw_env,
            term,
            raw_atoms,
            self.decimal.scale(),
            self.min_bound,
            self.max_bound,
        )? {
            Some(val) => {
                self.data.push(val);
                self.valid.push_valid();
                Ok(())
            }
            None => self.push_gap(row_idx, Gap::Null),
        }
    }

    #[inline]
    fn push_gap(&mut self, row_idx: usize, gap: Gap) -> Result<(), Atom> {
        self.valid.push_gap(row_idx, gap)?;
        self.data.push(D::default());
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        // SAFETY: `D` is `self.decimal.canonical_values_type()`, all valid values were checked
        // against `min_bound..=max_bound`, and `self.valid` matches `self.data.len()`.
        unsafe {
            DecimalArray::new_unchecked::<D>(frozen(self.data), self.decimal, self.valid.finish())
        }
        .into_array()
    }
}

#[allow(dead_code)]
enum DecimalColBuilder {
    I8(DecimalColData<i8>),
    I16(DecimalColData<i16>),
    I32(DecimalColData<i32>),
    I64(DecimalColData<i64>),
    I128(DecimalColData<i128>),
    I256(DecimalColData<vortex::dtype::i256>),
}

#[allow(dead_code)]
impl DecimalColBuilder {
    fn new(decimal: DecimalDType, nullable: bool, capacity: usize) -> Self {
        use vortex::dtype::DecimalType;
        match decimal.canonical_values_type() {
            DecimalType::I8 => Self::I8(DecimalColData::new(decimal, nullable, capacity)),
            DecimalType::I16 => Self::I16(DecimalColData::new(decimal, nullable, capacity)),
            DecimalType::I32 => Self::I32(DecimalColData::new(decimal, nullable, capacity)),
            DecimalType::I64 => Self::I64(DecimalColData::new(decimal, nullable, capacity)),
            DecimalType::I128 => Self::I128(DecimalColData::new(decimal, nullable, capacity)),
            DecimalType::I256 => Self::I256(DecimalColData::new(decimal, nullable, capacity)),
        }
    }

    #[inline]
    fn push_term(
        &mut self,
        env: Env<'_>,
        raw_env: *mut ErlNifEnv,
        term: ERL_NIF_TERM,
        raw_atoms: &RawAtoms,
        row_idx: usize,
    ) -> Result<(), Atom> {
        match self {
            Self::I8(b) => b.push_term(env, raw_env, term, raw_atoms, row_idx),
            Self::I16(b) => b.push_term(env, raw_env, term, raw_atoms, row_idx),
            Self::I32(b) => b.push_term(env, raw_env, term, raw_atoms, row_idx),
            Self::I64(b) => b.push_term(env, raw_env, term, raw_atoms, row_idx),
            Self::I128(b) => b.push_term(env, raw_env, term, raw_atoms, row_idx),
            Self::I256(b) => b.push_term(env, raw_env, term, raw_atoms, row_idx),
        }
    }

    #[inline]
    fn push_gap(&mut self, row_idx: usize, gap: Gap) -> Result<(), Atom> {
        match self {
            Self::I8(b) => b.push_gap(row_idx, gap),
            Self::I16(b) => b.push_gap(row_idx, gap),
            Self::I32(b) => b.push_gap(row_idx, gap),
            Self::I64(b) => b.push_gap(row_idx, gap),
            Self::I128(b) => b.push_gap(row_idx, gap),
            Self::I256(b) => b.push_gap(row_idx, gap),
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::I8(b) => b.finish(),
            Self::I16(b) => b.finish(),
            Self::I32(b) => b.finish(),
            Self::I64(b) => b.finish(),
            Self::I128(b) => b.finish(),
            Self::I256(b) => b.finish(),
        }
    }
}

/// Lists of any type, whose elements are one column.
struct ListBuilder {
    child: ColBuilder,
    /// The elements in `child`.
    elements: usize,
    /// The number of elements of each list, when it is fixed.
    size: Option<u32>,
    /// Where each list starts and how many elements it has. Unused when that is fixed.
    offsets: BufferMut<u64>,
    sizes: BufferMut<u64>,
    valid: LazyValidity,
    len: usize,
}

#[allow(dead_code)]
enum ColBuilder {
    I8(BufferMut<i8>, LazyValidity, Option<ExtDTypeRef>),
    I16(BufferMut<i16>, LazyValidity, Option<ExtDTypeRef>),
    I32(BufferMut<i32>, LazyValidity, Option<ExtDTypeRef>),
    I64(BufferMut<i64>, LazyValidity, Option<ExtDTypeRef>),
    U8(BufferMut<u8>, LazyValidity, Option<ExtDTypeRef>),
    U16(BufferMut<u16>, LazyValidity, Option<ExtDTypeRef>),
    U32(BufferMut<u32>, LazyValidity, Option<ExtDTypeRef>),
    U64(BufferMut<u64>, LazyValidity, Option<ExtDTypeRef>),
    F16(BufferMut<f16>, LazyValidity),
    F32(BufferMut<f32>, LazyValidity),
    F64(BufferMut<f64>, LazyValidity),
    Bool(BitBufferMut, LazyValidity),
    VarBin {
        builder: VarBinViewBuilder,
        text: bool,
        nullable: bool,
    },
    Uuid(BufferMut<u8>, LazyValidity, ExtDTypeRef, usize),
    Decimal(DecimalColBuilder),
    /// The columns of a struct, the validity of its rows and their number.
    Struct(Vec<RowColumn>, LazyValidity, usize),
    List(Box<ListBuilder>),
    Generic(Box<dyn ArrayBuilder>, DType),
}

#[allow(dead_code)]
impl ColBuilder {
    fn new(env: Env<'_>, dtype: &DType, capacity: usize) -> Self {
        let nullable = dtype.is_nullable();
        match dtype {
            DType::Primitive(ptype, _) => Self::new_primitive(*ptype, nullable, capacity, None),
            DType::Bool(_) => Self::Bool(
                BitBufferMut::with_capacity(capacity),
                LazyValidity::new(nullable, capacity),
            ),
            DType::Utf8(_) | DType::Binary(_) => Self::VarBin {
                builder: VarBinViewBuilder::with_capacity_in(
                    dtype.clone(),
                    capacity,
                    BufferAllocatorRef::statically_allocated().clone(),
                ),
                text: matches!(dtype, DType::Utf8(_)),
                nullable,
            },
            DType::Decimal(decimal, _) => {
                Self::Decimal(DecimalColBuilder::new(*decimal, nullable, capacity))
            }
            DType::Extension(ext)
                if ext.metadata_opt::<AnyTemporal>().is_some()
                    && matches!(ext.storage_dtype(), DType::Primitive(..)) =>
            {
                let ptype = ext.storage_dtype().as_ptype();
                Self::new_primitive(ptype, nullable, capacity, Some(ext.clone()))
            }
            DType::Extension(ext) if is_uuid(ext) => Self::Uuid(
                BufferMut::<u8>::with_capacity(capacity * UUID_BYTES),
                LazyValidity::new(nullable, capacity),
                ext.clone(),
                0,
            ),
            DType::Struct(fields, _) => {
                // More rows would be over the budget, as every value counts.
                let most = MAX_INPUT_BYTES / 16 / fields.nfields().max(1);
                let columns = engine::schema_fields(dtype)
                    .into_iter()
                    .flatten()
                    .map(|(name, child)| {
                        RowColumn::new(env, name, Self::below(env, &child, capacity.min(most)))
                    })
                    .collect();
                Self::Struct(columns, LazyValidity::new(nullable, capacity), 0)
            }
            DType::List(child, _) | DType::FixedSizeList(child, ..) => {
                let size = match dtype {
                    DType::FixedSizeList(_, size, _) => Some(*size),
                    _ => None,
                };
                let starts = if size.is_some() { 0 } else { capacity };
                Self::List(Box::new(ListBuilder {
                    child: Self::below(env, child, INITIAL_CHUNK_CAP),
                    elements: 0,
                    size,
                    offsets: BufferMut::with_capacity(starts),
                    sizes: BufferMut::with_capacity(starts),
                    valid: LazyValidity::new(nullable, capacity),
                    len: 0,
                }))
            }
            _ => Self::Generic(
                builder_with_capacity_in(
                    dtype,
                    capacity,
                    &BufferAllocatorRef::statically_allocated(),
                ),
                dtype.clone(),
            ),
        }
    }

    /// A column inside a struct or list.
    fn below(env: Env<'_>, dtype: &DType, capacity: usize) -> Self {
        // Vortex checks each value of a UUID type that declares a version.
        if let DType::Extension(ext) = dtype
            && is_uuid(ext)
            && !dtype.eq_ignore_nullability(&uuid_dtype())
        {
            let allocator = BufferAllocatorRef::statically_allocated();
            return Self::Generic(
                builder_with_capacity_in(dtype, capacity, &allocator),
                dtype.clone(),
            );
        }
        Self::new(env, dtype, capacity)
    }

    /// Whether the value added last is a time of day, and not within one.
    fn misplaced_time(&self) -> bool {
        let (count, ext) = match self {
            Self::I32(data, _, Some(ext)) => (data.last().map(|&count| count.into()), ext),
            Self::I64(data, _, Some(ext)) => (data.last().copied(), ext),
            _ => return false,
        };
        let Some(TemporalMetadata::Time(unit)) = ext.metadata_opt::<AnyTemporal>() else {
            return false;
        };
        let second: i64 = match unit {
            TimeUnit::Nanoseconds => 1_000_000_000,
            TimeUnit::Microseconds => 1_000_000,
            TimeUnit::Milliseconds => 1_000,
            TimeUnit::Seconds | TimeUnit::Days => 1,
        };
        count.is_some_and(|count| !(0..86_400 * second).contains(&count))
    }

    fn new_primitive(
        ptype: PType,
        nullable: bool,
        capacity: usize,
        ext: Option<ExtDTypeRef>,
    ) -> Self {
        let valid = LazyValidity::new(nullable, capacity);
        match ptype {
            PType::I8 => Self::I8(BufferMut::with_capacity(capacity), valid, ext),
            PType::I16 => Self::I16(BufferMut::with_capacity(capacity), valid, ext),
            PType::I32 => Self::I32(BufferMut::with_capacity(capacity), valid, ext),
            PType::I64 => Self::I64(BufferMut::with_capacity(capacity), valid, ext),
            PType::U8 => Self::U8(BufferMut::with_capacity(capacity), valid, ext),
            PType::U16 => Self::U16(BufferMut::with_capacity(capacity), valid, ext),
            PType::U32 => Self::U32(BufferMut::with_capacity(capacity), valid, ext),
            PType::U64 => Self::U64(BufferMut::with_capacity(capacity), valid, ext),
            PType::F16 => Self::F16(BufferMut::with_capacity(capacity), valid),
            PType::F32 => Self::F32(BufferMut::with_capacity(capacity), valid),
            PType::F64 => Self::F64(BufferMut::with_capacity(capacity), valid),
        }
    }

    /// Whether values are charged to the budget while they are added. The caller charges others.
    fn charges(&self) -> bool {
        matches!(self, Self::Struct(..) | Self::List(_) | Self::Generic(..))
    }

    /// Adds a value of a nested column, which is charged and checked with all below it as
    /// `scalar_input` does.
    fn push_charged(
        &mut self,
        env: Env<'_>,
        raw_env: *mut ErlNifEnv,
        val: ERL_NIF_TERM,
        raw_atoms: &RawAtoms,
        index: usize,
        budget: &mut usize,
    ) -> Result<(), Atom> {
        if !self.charges() {
            *budget = budget.checked_sub(16).ok_or_else(atoms::resource_limit)?;
        }
        let mut payload = 0;
        self.push_term(env, raw_env, val, raw_atoms, index, &mut payload, budget)?;
        if self.misplaced_time() {
            return Err(atoms::schema_mismatch());
        }
        *budget = budget
            .checked_sub(payload)
            .ok_or_else(atoms::resource_limit)?;
        Ok(())
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn push_term(
        &mut self,
        env: Env<'_>,
        raw_env: *mut ErlNifEnv,
        val: ERL_NIF_TERM,
        raw_atoms: &RawAtoms,
        row_idx: usize,
        payload: &mut usize,
        budget: &mut usize,
    ) -> Result<(), Atom> {
        macro_rules! push_signed {
            ($data:expr, $valid:expr, $ext:expr, $T:ty) => {{
                let temporal = $ext.as_ref().and_then(|e| e.metadata_opt::<AnyTemporal>());
                match decode_signed_raw::<$T>(env, raw_env, val, raw_atoms, temporal.as_ref())? {
                    Some(v) => {
                        $data.push(v);
                        $valid.push_valid();
                    }
                    None => {
                        $valid.push_null(row_idx)?;
                        $data.push(0);
                    }
                }
                Ok(())
            }};
        }
        macro_rules! push_unsigned {
            ($data:expr, $valid:expr, $ext:expr, $T:ty) => {{
                let temporal = $ext.as_ref().and_then(|e| e.metadata_opt::<AnyTemporal>());
                match decode_unsigned_raw::<$T>(env, raw_env, val, raw_atoms, temporal.as_ref())? {
                    Some(v) => {
                        $data.push(v);
                        $valid.push_valid();
                    }
                    None => {
                        $valid.push_null(row_idx)?;
                        $data.push(0);
                    }
                }
                Ok(())
            }};
        }
        macro_rules! push_float {
            ($data:expr, $valid:expr, $T:ty) => {{
                match decode_float_raw::<$T>(raw_env, val, raw_atoms)? {
                    Some(v) => {
                        $data.push(v);
                        $valid.push_valid();
                    }
                    None => {
                        $valid.push_null(row_idx)?;
                        $data.push(<$T>::default());
                    }
                }
                Ok(())
            }};
        }

        match self {
            Self::I8(d, v, ext) => push_signed!(d, v, ext, i8),
            Self::I16(d, v, ext) => push_signed!(d, v, ext, i16),
            Self::I32(d, v, ext) => push_signed!(d, v, ext, i32),
            Self::I64(d, v, ext) => push_signed!(d, v, ext, i64),
            Self::U8(d, v, ext) => push_unsigned!(d, v, ext, u8),
            Self::U16(d, v, ext) => push_unsigned!(d, v, ext, u16),
            Self::U32(d, v, ext) => push_unsigned!(d, v, ext, u32),
            Self::U64(d, v, ext) => push_unsigned!(d, v, ext, u64),
            Self::F16(d, v) => push_float!(d, v, f16),
            Self::F32(d, v) => push_float!(d, v, f32),
            Self::F64(d, v) => push_float!(d, v, f64),
            Self::Bool(d, v) => match decode_bool_raw(val, raw_atoms)? {
                Some(b) => {
                    d.append(b);
                    v.push_valid();
                    Ok(())
                }
                None => {
                    v.push_null(row_idx)?;
                    d.append_false();
                    Ok(())
                }
            },
            Self::VarBin {
                builder,
                text,
                nullable,
            } => decode_varbin_raw(
                env, raw_env, val, raw_atoms, *text, *nullable, payload, builder,
            ),
            Self::Uuid(d, v, _, len) => match decode_uuid_raw(raw_env, val, raw_atoms)? {
                Some(uuid) => {
                    d.extend_from_slice(&uuid);
                    v.push_valid();
                    *len += 1;
                    Ok(())
                }
                None => {
                    v.push_null(row_idx)?;
                    d.extend_from_slice(&[0u8; UUID_BYTES]);
                    *len += 1;
                    Ok(())
                }
            },
            Self::Decimal(b) => b.push_term(env, raw_env, val, raw_atoms, row_idx),
            Self::Struct(columns, valid, len) => {
                *budget = budget.checked_sub(16).ok_or_else(atoms::resource_limit)?;
                if val == raw_atoms.nil {
                    return self.push_gap(row_idx, Gap::Null);
                }
                for column in columns.iter_mut() {
                    let value = column
                        .find(raw_env, val)
                        .ok_or_else(atoms::schema_mismatch)?;
                    column
                        .builder
                        .push_charged(env, raw_env, value, raw_atoms, *len, budget)?;
                }
                let mut size = 0;
                if unsafe { enif_get_map_size(raw_env, val, &mut size) } == 0
                    || size != columns.len()
                {
                    return Err(atoms::schema_mismatch());
                }
                valid.push_valid();
                *len += 1;
                Ok(())
            }
            Self::List(list) => {
                *budget = budget.checked_sub(16).ok_or_else(atoms::resource_limit)?;
                if val == raw_atoms.nil {
                    return list.push_gap(Gap::Null);
                }
                list.push_term(env, raw_env, val, raw_atoms, budget)
            }
            Self::Generic(builder, dtype) => {
                let term = unsafe { Term::new(env, val) };
                let scalar = scalar_input(term, dtype, budget)?;
                builder
                    .append_scalar(&scalar)
                    .map_err(|_| atoms::schema_mismatch())
            }
        }
    }

    /// Adds a null that a row does not mention.
    #[inline]
    fn push_null(&mut self, row_idx: usize, budget: &mut usize) -> Result<(), Atom> {
        if self.charges() {
            *budget = budget.checked_sub(16).ok_or_else(atoms::resource_limit)?;
        }
        self.push_gap(row_idx, Gap::Null)
    }

    fn push_gap(&mut self, index: usize, gap: Gap) -> Result<(), Atom> {
        macro_rules! push_zero {
            ($data:expr, $valid:expr) => {{
                $valid.push_gap(index, gap)?;
                $data.push(Default::default());
            }};
        }
        match self {
            Self::I8(d, v, _) => push_zero!(d, v),
            Self::I16(d, v, _) => push_zero!(d, v),
            Self::I32(d, v, _) => push_zero!(d, v),
            Self::I64(d, v, _) => push_zero!(d, v),
            Self::U8(d, v, _) => push_zero!(d, v),
            Self::U16(d, v, _) => push_zero!(d, v),
            Self::U32(d, v, _) => push_zero!(d, v),
            Self::U64(d, v, _) => push_zero!(d, v),
            Self::F16(d, v) => push_zero!(d, v),
            Self::F32(d, v) => push_zero!(d, v),
            Self::F64(d, v) => push_zero!(d, v),
            Self::Bool(d, v) => {
                v.push_gap(index, gap)?;
                d.append_false();
            }
            Self::VarBin {
                builder, nullable, ..
            } => {
                if gap == Gap::Null && !*nullable {
                    return Err(atoms::schema_mismatch());
                }
                builder.append_defaults(1);
            }
            Self::Uuid(d, v, _, len) => {
                v.push_gap(index, gap)?;
                d.extend_from_slice(&[0u8; UUID_BYTES]);
                *len += 1;
            }
            Self::Decimal(b) => b.push_gap(index, gap)?,
            Self::Struct(columns, valid, len) => {
                valid.push_gap(*len, gap)?;
                for column in columns {
                    column.builder.push_gap(*len, Gap::Below)?;
                }
                *len += 1;
            }
            Self::List(list) => list.push_gap(gap)?,
            Self::Generic(builder, dtype) => {
                if gap == Gap::Null && !dtype.is_nullable() {
                    return Err(atoms::schema_mismatch());
                }
                builder.append_defaults(1);
            }
        }
        Ok(())
    }

    /// Makes a column not nullable if it got no nulls. This is for guessed types.
    fn tighten(&mut self) {
        match self {
            Self::I64(_, valid, _) | Self::F64(_, valid) | Self::Bool(_, valid) => {
                valid.nullable &= valid.bits.is_some();
            }
            Self::Struct(_, valid, _) => valid.nullable &= valid.bits.is_some(),
            Self::List(list) => list.valid.nullable &= list.valid.bits.is_some(),
            // Its builder knows whether there are nulls.
            Self::VarBin { nullable, .. } => *nullable = false,
            _ => {}
        }
    }

    fn finish(self) -> Result<ArrayRef, Atom> {
        fn wrap_ext(storage: ArrayRef, ext: Option<ExtDTypeRef>) -> Result<ArrayRef, Atom> {
            match ext {
                Some(ext) => ExtensionArray::try_new(ext, storage)
                    .map(IntoArray::into_array)
                    .map_err(|_| atoms::schema_mismatch()),
                None => Ok(storage),
            }
        }
        match self {
            Self::I8(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::I16(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::I32(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::I64(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::U8(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::U16(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::U32(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::U64(d, v, ext) => {
                wrap_ext(PrimitiveArray::new(frozen(d), v.finish()).into_array(), ext)
            }
            Self::F16(d, v) => Ok(PrimitiveArray::new(frozen(d), v.finish()).into_array()),
            Self::F32(d, v) => Ok(PrimitiveArray::new(frozen(d), v.finish()).into_array()),
            Self::F64(d, v) => Ok(PrimitiveArray::new(frozen(d), v.finish()).into_array()),
            Self::Bool(d, v) => Ok(BoolArray::new(d.freeze(), v.finish()).into_array()),
            Self::VarBin {
                mut builder,
                nullable,
                ..
            } => {
                let array = builder.finish_into_varbinview();
                let valid = array.validity().map_err(|_| atoms::internal())?;
                if nullable || !matches!(valid, Validity::AllValid) {
                    return Ok(array.into_array());
                }
                let parts = array.into_data_parts();
                // SAFETY: Only the nullability changes, and there are no nulls.
                let array = unsafe {
                    VarBinViewArray::new_handle_unchecked(
                        parts.views,
                        parts.buffers,
                        parts.dtype.as_nonnullable(),
                        Validity::NonNullable,
                    )
                };
                Ok(array.into_array())
            }
            Self::Uuid(d, v, ext, len) => {
                let bytes = PrimitiveArray::new(frozen(d), Validity::NonNullable).into_array();
                FixedSizeListArray::try_new(bytes, UUID_BYTES as u32, v.finish(), len)
                    .and_then(|storage| ExtensionArray::try_new(ext, storage.into_array()))
                    .map(IntoArray::into_array)
                    .map_err(|_| atoms::schema_mismatch())
            }
            Self::Decimal(b) => Ok(b.finish()),
            Self::Struct(columns, valid, len) => {
                let mut names = Vec::with_capacity(columns.len());
                let mut children = Vec::with_capacity(columns.len());
                for column in columns {
                    names.push(column.name);
                    children.push(column.builder.finish()?);
                }
                let names = FieldNames::from_iter(names.iter().map(String::as_str));
                StructArray::try_new(names, children, len, valid.finish())
                    .map(IntoArray::into_array)
                    .map_err(|_| atoms::schema_mismatch())
            }
            Self::List(list) => list.finish(),
            Self::Generic(mut builder, _) => Ok(builder.finish()),
        }
    }
}

#[allow(dead_code)]
struct RowColumn {
    name: String,
    bin_key: ERL_NIF_TERM,
    atom_key: Option<ERL_NIF_TERM>,
    prefer_atom: bool,
    builder: ColBuilder,
}

impl RowColumn {
    fn new(env: Env<'_>, name: &str, builder: ColBuilder) -> Self {
        Self {
            name: name.to_owned(),
            bin_key: binary(env, name.as_bytes()).as_c_arg(),
            atom_key: existing_atom(env, name).map(Atom::as_c_arg),
            prefer_atom: false,
            builder,
        }
    }

    /// Takes values only from this key, whether it is an atom or text.
    fn only(&mut self, key: Term<'_>) {
        self.bin_key = key.as_c_arg();
        self.atom_key = None;
    }

    /// The value of this column in a map with text or atoms as keys. The kind of key that was
    /// there last is tried first. Nothing is found in other terms.
    #[inline]
    fn find(&mut self, raw_env: *mut ErlNifEnv, map: ERL_NIF_TERM) -> Option<ERL_NIF_TERM> {
        let get = |key: ERL_NIF_TERM| {
            let mut value: ERL_NIF_TERM = 0;
            (unsafe { enif_get_map_value(raw_env, map, key, &mut value) } != 0).then_some(value)
        };
        if self.prefer_atom {
            return self.atom_key.and_then(get).or_else(|| get(self.bin_key));
        }
        get(self.bin_key).or_else(|| {
            let value = self.atom_key.and_then(get);
            self.prefer_atom = value.is_some();
            value
        })
    }
}

impl ListBuilder {
    fn push_term(
        &mut self,
        env: Env<'_>,
        raw_env: *mut ErlNifEnv,
        mut list: ERL_NIF_TERM,
        raw_atoms: &RawAtoms,
        budget: &mut usize,
    ) -> Result<(), Atom> {
        let mut len: u32 = 0;
        if unsafe { enif_get_list_length(raw_env, list, &mut len) } == 0 {
            return Err(atoms::schema_mismatch());
        }
        if len as usize > *budget / 16 {
            return Err(atoms::resource_limit());
        }
        let start = self.elements;
        let mut head: ERL_NIF_TERM = 0;
        while unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) } != 0 {
            self.child
                .push_charged(env, raw_env, head, raw_atoms, self.elements, budget)?;
            self.elements += 1;
        }
        if self.size.is_some_and(|size| size != len) {
            return Err(atoms::schema_mismatch());
        }
        self.valid.push_valid();
        self.push_start(start);
        Ok(())
    }

    fn push_gap(&mut self, gap: Gap) -> Result<(), Atom> {
        self.valid.push_gap(self.len, gap)?;
        let start = self.elements;
        for _ in 0..self.size.unwrap_or(0) {
            self.child.push_gap(self.elements, Gap::Below)?;
            self.elements += 1;
        }
        self.push_start(start);
        Ok(())
    }

    /// Ends a list whose elements begin at `start`.
    fn push_start(&mut self, start: usize) {
        if self.size.is_none() {
            self.offsets.push(start as u64);
            self.sizes.push((self.elements - start) as u64);
        }
        self.len += 1;
    }

    fn finish(self) -> Result<ArrayRef, Atom> {
        let elements = self.child.finish()?;
        let valid = self.valid.finish();
        if let Some(size) = self.size {
            return FixedSizeListArray::try_new(elements, size, valid, self.len)
                .map(IntoArray::into_array)
                .map_err(|_| atoms::schema_mismatch());
        }
        let index = |data| PrimitiveArray::new(frozen(data), Validity::NonNullable).into_array();
        // SAFETY: every list was added with one offset, one size and one validity, and the lists
        // follow each other in `elements` in order, without gaps or overlaps.
        let lists = unsafe {
            ListViewArray::new_unchecked(elements, index(self.offsets), index(self.sizes), valid)
                .with_zero_copy_to_list(true)
        };
        Ok(lists.into_array())
    }
}

/// Decodes a BEAM list of row maps directly into a `StructArray` in a single pass,
/// using pre-encoded binary/existing-atom keys and raw `enif_*` typed column builders.
/// Wired into `#[rustler::nif] fn array_from_rows` in Wave 2.
///
/// With `guessed`, the types come from the first rows, whose keys these are. Then a row with the same
/// name as the other kind of key is an error, and columns that get no nulls are not nullable.
#[allow(dead_code)]
pub fn rows_input(
    env: Env<'_>,
    rows: Term<'_>,
    schema: Vec<(String, DType)>,
    missing_nil: bool,
    guessed: Option<&[Term<'_>]>,
    budget: &mut usize,
    max_rows: usize,
) -> Result<ArrayRef, (Atom, Option<String>, usize)> {
    if schema.is_empty() {
        return Err((atoms::schema_mismatch(), None, 0));
    }
    if schema.len() > MAX_FIELDS {
        return Err((atoms::resource_limit(), None, 0));
    }
    let raw_env = env.as_c_arg();
    let mut raw_len: u32 = 0;
    if unsafe { enif_get_list_length(raw_env, rows.as_c_arg(), &mut raw_len) } == 0 {
        return Err((atoms::schema_mismatch(), None, 0));
    }
    let len = raw_len as usize;
    if len > max_rows || len > MAX_INPUT_ROWS {
        return Err((atoms::resource_limit(), None, 0));
    }
    let total_cells = schema
        .len()
        .checked_mul(len)
        .and_then(|n| n.checked_mul(16))
        .ok_or_else(|| (atoms::resource_limit(), None, 0))?;
    if total_cells > *budget {
        return Err((atoms::resource_limit(), None, 0));
    }

    let mut seen_names = std::collections::HashSet::with_capacity(schema.len());
    let mut columns = Vec::with_capacity(schema.len());
    let mut fast_cols = 0usize;
    for (index, (name, col_dtype)) in schema.into_iter().enumerate() {
        if !seen_names.insert(name.clone()) || name.len() > 4096 {
            return Err((atoms::schema_mismatch(), None, 0));
        }
        let mut column = RowColumn::new(env, &name, ColBuilder::new(env, &col_dtype, len));
        if let Some(key) = guessed.and_then(|keys| keys.get(index)) {
            column.only(*key);
        }
        if !column.builder.charges() {
            fast_cols += 1;
        }
        columns.push(column);
    }

    // Charge all fast-path columns upfront; the others charge what they add.
    let fast_cost = fast_cols
        .checked_mul(len)
        .and_then(|n| n.checked_mul(16))
        .ok_or_else(|| (atoms::resource_limit(), None, 0))?;
    *budget = budget
        .checked_sub(fast_cost)
        .ok_or_else(|| (atoms::resource_limit(), None, 0))?;

    let raw_atoms = RawAtoms::get();
    let struct_key = atoms::__struct__().as_c_arg();
    let ncols = columns.len();
    let mut list = rows.as_c_arg();
    let mut row: ERL_NIF_TERM = 0;
    let mut payload = 0usize;

    for row_idx in 0..len {
        let ok = unsafe { enif_get_list_cell(raw_env, list, &mut row, &mut list) };
        debug_assert_ne!(ok, 0);

        let mut map_size: usize = 0;
        if unsafe { enif_get_map_size(raw_env, row, &mut map_size) } == 0 {
            return Err((atoms::schema_mismatch(), None, row_idx));
        }
        let mut dummy: ERL_NIF_TERM = 0;
        if unsafe { enif_get_map_value(raw_env, row, struct_key, &mut dummy) } != 0 {
            return Err((atoms::schema_mismatch(), None, row_idx));
        }
        if !missing_nil && map_size != ncols {
            return Err((atoms::schema_mismatch(), None, row_idx));
        }

        let mut found = 0usize;
        for col in &mut columns {
            if let Some(val) = col.find(raw_env, row) {
                found += 1;
                col.builder
                    .push_term(env, raw_env, val, &raw_atoms, row_idx, &mut payload, budget)
                    .map_err(|code| (code, Some(col.name.clone()), row_idx))?;
            } else if missing_nil {
                col.builder
                    .push_null(row_idx, budget)
                    .map_err(|code| (code, Some(col.name.clone()), row_idx))?;
            } else {
                return Err((atoms::schema_mismatch(), Some(col.name.clone()), row_idx));
            }
        }
        if found != map_size {
            return Err((atoms::schema_mismatch(), None, row_idx));
        }
    }

    *budget = budget
        .checked_sub(payload)
        .ok_or_else(|| (atoms::resource_limit(), None, 0))?;

    let mut names = Vec::with_capacity(ncols);
    let mut children = Vec::with_capacity(ncols);
    for mut col in columns {
        if guessed.is_some() {
            col.builder.tighten();
        }
        let array = col
            .builder
            .finish()
            .map_err(|code| (code, Some(col.name.clone()), 0))?;
        names.push(col.name);
        children.push(array);
    }

    StructArray::try_new(
        FieldNames::from_iter(names.iter().map(String::as_str)),
        children,
        len,
        Nullability::NonNullable.into(),
    )
    .map(IntoArray::into_array)
    .map_err(|_| (atoms::schema_mismatch(), None, 0))
}

fn encode_float(env: Env<'_>, value: f64) -> Term<'_> {
    if value.is_finite() {
        value.encode(env)
    } else if value.is_nan() {
        atoms::nan().encode(env)
    } else if value.is_sign_positive() {
        atoms::infinity().encode(env)
    } else {
        atoms::neg_infinity().encode(env)
    }
}

pub fn scalar_output<'a>(
    env: Env<'a>,
    scalar: &Scalar,
    budget: &mut usize,
    depth: usize,
    style: &Style,
) -> Result<Term<'a>, Atom> {
    if depth >= MAX_DEPTH {
        return Err(atoms::resource_limit());
    }
    *budget = budget.checked_sub(32).ok_or_else(atoms::resource_limit)?;

    if let DType::Extension(ext) = scalar.dtype() {
        if is_uuid(ext) {
            let storage = scalar.as_extension().to_storage_scalar();
            let Some(ScalarValue::Tuple(values)) = storage.value() else {
                return Ok(atoms::nil().encode(env));
            };
            let bytes: Vec<u8> = values
                .iter()
                .filter_map(|value| match value {
                    Some(ScalarValue::Primitive(PValue::U8(byte))) => Some(*byte),
                    _ => None,
                })
                .collect();
            return Ok(style.uuid(env, &bytes));
        }
        if ext.metadata_opt::<AnyTemporal>().is_none() {
            return Err(atoms::unsupported_type());
        }
        return scalar_output(
            env,
            &scalar.as_extension().to_storage_scalar(),
            budget,
            depth + 1,
            style,
        );
    }
    Ok(match scalar.value() {
        None => atoms::nil().encode(env),
        Some(ScalarValue::Bool(value)) => value.encode(env),
        Some(ScalarValue::Decimal(value)) => unscaled_output(env, value, false)?,

        Some(ScalarValue::Primitive(value)) => match *value {
            PValue::U8(v) => v.to_term(env),
            PValue::U16(v) => v.to_term(env),
            PValue::U32(v) => v.to_term(env),
            PValue::U64(v) => v.to_term(env),
            PValue::I8(v) => v.to_term(env),
            PValue::I16(v) => v.to_term(env),
            PValue::I32(v) => v.to_term(env),
            PValue::I64(v) => v.to_term(env),
            PValue::F16(v) => v.to_term(env),
            PValue::F32(v) => v.to_term(env),
            PValue::F64(v) => v.to_term(env),
        },
        Some(ScalarValue::Utf8(text)) => {
            *budget = budget
                .checked_sub(text.len())
                .ok_or_else(atoms::resource_limit)?;
            text.as_str().encode(env)
        }
        Some(ScalarValue::Binary(bytes)) => {
            *budget = budget
                .checked_sub(bytes.len())
                .ok_or_else(atoms::resource_limit)?;
            binary(env, bytes.as_slice())
        }
        Some(ScalarValue::Tuple(fields)) => match scalar.dtype() {
            DType::Struct(..) => {
                let pairs = engine::schema_fields(scalar.dtype())
                    .into_iter()
                    .flatten()
                    .zip(fields)
                    .map(|((name, child), value)| {
                        let scalar = Scalar::try_new(child, value.clone())
                            .map_err(|_| atoms::invalid_format())?;
                        let term = scalar_output(env, &scalar, budget, depth + 1, style)?;
                        Ok((style.key(env, name.as_ref()), term))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Term::map_from_pairs(env, &pairs).map_err(|_| atoms::internal())?
            }
            DType::List(child, _) | DType::FixedSizeList(child, _, _) => {
                let values = fields
                    .iter()
                    .map(|value| {
                        let scalar = Scalar::try_new(child.as_ref().clone(), value.clone())
                            .map_err(|_| atoms::invalid_format())?;
                        scalar_output(env, &scalar, budget, depth + 1, style)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                values.encode(env)
            }
            _ => return Err(atoms::unsupported_type()),
        },
        _ => return Err(atoms::unsupported_type()),
    })
}

fn encode_unit(unit: TimeUnit) -> Atom {
    match unit {
        TimeUnit::Nanoseconds => atoms::ns(),
        TimeUnit::Microseconds => atoms::us(),
        TimeUnit::Milliseconds => atoms::ms(),
        TimeUnit::Seconds => atoms::seconds(),
        TimeUnit::Days => atoms::days(),
    }
}

fn decode_unit(term: Term) -> Result<TimeUnit, Atom> {
    let unit: Atom = term.decode().map_err(|_| atoms::schema_mismatch())?;
    [
        TimeUnit::Nanoseconds,
        TimeUnit::Microseconds,
        TimeUnit::Milliseconds,
        TimeUnit::Seconds,
        TimeUnit::Days,
    ]
    .into_iter()
    .find(|candidate| encode_unit(*candidate) == unit)
    .ok_or_else(atoms::schema_mismatch)
}

pub fn unscaled_input(term: Term) -> Result<i256, Atom> {
    let mut v: i64 = 0;
    if unsafe { enif_get_int64(term.get_env().as_c_arg(), term.as_c_arg(), &mut v) } != 0 {
        return Ok(i256::from(v));
    }
    if !term.is_integer() {
        return Err(atoms::schema_mismatch());
    }
    // SMALL_BIG_EXT is the Erlang external form of integers below 256 magnitude bytes.
    // Vortex decimals use at most 32 of those bytes.
    let external = term.to_binary();
    let [131, 110, length, sign, digits @ ..] = external.as_slice() else {
        return Err(atoms::overflow());
    };
    if usize::from(*length) != digits.len() || digits.len() > 32 || *sign > 1 {
        return Err(atoms::overflow());
    }
    let mut buffer = [0; 32];
    buffer[..digits.len()].copy_from_slice(digits);
    let value = i256::from_le_bytes(buffer);
    if value.is_negative() {
        return Err(atoms::overflow());
    }
    Ok(if *sign == 1 {
        value.wrapping_neg()
    } else {
        value
    })
}

/// The unscaled integer of a decimal, or its magnitude.
pub fn unscaled_output<'a>(
    env: Env<'a>,
    value: &DecimalValue,
    magnitude: bool,
) -> Result<Term<'a>, Atom> {
    // The encoder negates negative values, and the smallest one has more than 38 digits.
    if let Some(value) = value.cast::<i128>().filter(|value| *value != i128::MIN) {
        let value = if magnitude { value.abs() } else { value };
        return Ok(value.encode(env));
    }
    let DecimalValue::I256(value) = *value else {
        return Err(atoms::internal());
    };
    let value: i256 = value.into();
    let absolute = if value.is_negative() {
        value.wrapping_neg()
    } else {
        value
    };
    let sign = (value.is_negative() && !magnitude) as u8;
    let digits = absolute.to_le_bytes();
    let mut term = [0; 36];
    term[..4].copy_from_slice(&[131, 110, 32, sign]);
    term[4..].copy_from_slice(&digits);
    env.binary_to_term(&term)
        .map(|(value, _)| value)
        .ok_or_else(atoms::internal)
}

/// Builds an extension dtype through the upstream protobuf path, so a registered ID resolves
/// to its plugin and an unknown ID becomes a foreign placeholder that keeps its metadata.
fn extension_dtype(id: String, metadata: Vec<u8>, storage: &DType) -> Result<DType, Atom> {
    use vortex::proto::dtype as pb;
    let storage = pb::DType::try_from(storage).map_err(|_| atoms::unsupported_type())?;
    let proto = pb::DType {
        dtype_type: Some(pb::d_type::DtypeType::Extension(Box::new(pb::Extension {
            id,
            storage_dtype: Some(Box::new(storage)),
            metadata: Some(metadata),
        }))),
    };
    let session = &crate::request::executor()?.session;
    DType::from_proto(&proto, session).map_err(|_| atoms::schema_mismatch())
}
