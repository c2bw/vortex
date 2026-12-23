use arrow_buffer::i256;
use rustler::{Atom, Binary, Encoder, Env, NewBinary, Term};
use vortex::array::arrays::{ExtensionArray, FixedSizeListArray, PrimitiveArray};
use vortex::array::builders::{ArrayBuilder, VarBinViewBuilder, builder_with_capacity_in};
use vortex::array::match_each_native_ptype;
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray};
use vortex::buffer::{BitBufferMut, BufferMut, ByteBuffer};
use vortex::dtype::extension::{ExtDType, ExtDTypeRef};
use vortex::dtype::half::f16;
use vortex::dtype::{DType, DecimalDType, NativePType, Nullability, PType};
use vortex::encodings::uuid::{Uuid, UuidMetadata};
use vortex::mask::Mask;
use vortex::scalar::DecimalValue;
use vortex::scalar::PValue;
use vortex::scalar::{Scalar, ScalarValue};
use vortex::temporal::datetime::{
    AnyTemporal, Date, Duration, TemporalMetadata, Time, TimeUnit, Timestamp,
};

use crate::{atoms, calendar, engine};

pub const MAX_DEPTH: usize = 32;
/// The most fields of a struct that a caller declares, or that comes from Arrow.
pub const MAX_FIELDS: usize = 10_000;
const MAX_INPUT_ROWS: usize = 1_000_000;
pub const MAX_INPUT_BYTES: usize = 64 * 1024 * 1024;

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

pub fn binary<'a>(env: Env<'a>, data: &[u8]) -> Term<'a> {
    let mut buffer = NewBinary::new(env, data.len());
    buffer.as_mut_slice().copy_from_slice(data);
    buffer.into()
}

const UUID_BYTES: usize = 16;

/// The UUID type without a declared version. Others keep their metadata as extension types.
fn uuid_dtype() -> DType {
    ExtDType::try_with_vtable(Uuid, UuidMetadata::default(), Nullability::NonNullable)
        .map(|dtype| DType::Extension(dtype.erased()))
        .unwrap_or(DType::Null)
}

pub fn is_uuid(ext: &ExtDTypeRef) -> bool {
    ext.id().as_ref() == "vortex.uuid"
}

/// Reads a UUID from its 16 bytes or its text form.
fn uuid_input(term: Term) -> Result<[u8; UUID_BYTES], Atom> {
    let bytes: Binary = term.decode().map_err(|_| atoms::schema_mismatch())?;
    let bytes = bytes.as_slice();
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
    if term.decode::<Atom>().ok() == Some(atoms::nil()) {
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
                    Err(_) => Atom::existing_from_str(term.get_env(), field)
                        .ok()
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

pub fn vector_input(
    values: Term,
    dtype: &DType,
    budget: &mut usize,
) -> Result<ArrayRef, (Atom, usize)> {
    let len = values
        .list_length()
        .map_err(|_| (atoms::schema_mismatch(), 0))?;
    if len > MAX_INPUT_ROWS || len > *budget / 16 {
        return Err((atoms::resource_limit(), 0));
    }
    let values: rustler::ListIterator =
        values.decode().map_err(|_| (atoms::schema_mismatch(), 0))?;
    column_input(values, len, dtype, budget)
}

/// Decodes numbers, or calendar structs when the column is temporal.
fn primitive_input(
    values: rustler::ListIterator,
    len: usize,
    ptype: PType,
    nullability: Nullability,
    present: &mut impl FnMut(Term) -> Result<bool, Atom>,
    temporal: Option<&TemporalMetadata>,
) -> Result<ArrayRef, (Atom, usize)> {
    match_each_native_ptype!(ptype, |T| {
        let decode = |term: Term| match temporal {
            Some(metadata) if term.is_map() => {
                T::from_count(calendar::temporal_input(term, metadata)?).ok_or_else(atoms::overflow)
            }
            _ => T::from_term(term),
        };
        let mut data = BufferMut::<T>::with_capacity(len);
        let mut valid = BitBufferMut::with_capacity(len);
        for (index, term) in values.enumerate() {
            let value = present(term)
                .and_then(|present| present.then(|| decode(term)).transpose())
                .map_err(|code| (code, index))?;
            valid.append(value.is_some());
            data.push(value.unwrap_or_default());
        }
        let validity = Validity::from_mask(Mask::from_buffer(valid.freeze()), nullability);
        Ok(PrimitiveArray::new(data.freeze(), validity).into_array())
    })
}

/// Decodes flat columns straight into their buffers, and other columns value by value.
fn column_input(
    values: rustler::ListIterator,
    len: usize,
    dtype: &DType,
    budget: &mut usize,
) -> Result<ArrayRef, (Atom, usize)> {
    let nullability = dtype.nullability();
    let nil = atoms::nil();
    // Returns whether the term holds a value, after charging it to the budget.
    let mut present = |term: Term| {
        *budget = budget.checked_sub(16).ok_or_else(atoms::resource_limit)?;
        if term.is_atom() && term.decode::<Atom>().is_ok_and(|atom| atom == nil) {
            return if nullability.is_nullable() {
                Ok(false)
            } else {
                Err(atoms::schema_mismatch())
            };
        }
        Ok(true)
    };
    match dtype {
        DType::Primitive(ptype, _) => {
            primitive_input(values, len, *ptype, nullability, &mut present, None)
        }
        DType::Extension(ext)
            if ext.metadata_opt::<AnyTemporal>().is_some()
                && matches!(ext.storage_dtype(), DType::Primitive(..)) =>
        {
            let metadata = ext.metadata_opt::<AnyTemporal>();
            let ptype = ext.storage_dtype().as_ptype();
            let storage = primitive_input(
                values,
                len,
                ptype,
                nullability,
                &mut present,
                metadata.as_ref(),
            )?;
            ExtensionArray::try_new(ext.clone(), storage)
                .map(IntoArray::into_array)
                .map_err(|_| (atoms::schema_mismatch(), 0))
        }
        DType::Extension(ext) if is_uuid(ext) => {
            let mut data = BufferMut::<u8>::with_capacity(len * UUID_BYTES);
            let mut valid = BitBufferMut::with_capacity(len);
            for (index, term) in values.enumerate() {
                let value = present(term)
                    .and_then(|present| present.then(|| uuid_input(term)).transpose())
                    .map_err(|code| (code, index))?;
                valid.append(value.is_some());
                data.extend_from_slice(&value.unwrap_or_default());
            }
            let validity = Validity::from_mask(Mask::from_buffer(valid.freeze()), nullability);
            let bytes = PrimitiveArray::new(data.freeze(), Validity::NonNullable).into_array();
            FixedSizeListArray::try_new(bytes, UUID_BYTES as u32, validity, len)
                .and_then(|storage| ExtensionArray::try_new(ext.clone(), storage.into_array()))
                .map(IntoArray::into_array)
                .map_err(|_| (atoms::schema_mismatch(), 0))
        }
        DType::Utf8(_) | DType::Binary(_) => {
            let text = matches!(dtype, DType::Utf8(_));
            let mut builder = VarBinViewBuilder::with_capacity_in(
                dtype.clone(),
                len,
                vortex::buffer::BufferAllocatorRef::statically_allocated().clone(),
            );
            let mut payload = 0;
            for (index, term) in values.enumerate() {
                if !present(term).map_err(|code| (code, index))? {
                    builder.append_null();
                    continue;
                }
                let mut append = |bytes: &[u8]| {
                    payload += bytes.len();
                    if payload > MAX_INPUT_BYTES {
                        return Err(atoms::resource_limit());
                    }
                    builder.append_value(bytes);
                    Ok(())
                };
                let result = if text {
                    text_input(term, |text| append(text.as_bytes()))
                } else {
                    term.decode()
                        .map_err(|_| atoms::schema_mismatch())
                        .map(|bytes: Binary| append(bytes.as_slice()))
                };
                result
                    .and_then(|appended| appended)
                    .map_err(|code| (code, index))?;
            }
            // The rows were charged above.
            *budget = budget
                .checked_sub(payload)
                .ok_or_else(|| (atoms::resource_limit(), 0))?;
            Ok(builder.finish_into_varbinview().into_array())
        }
        _ => {
            let mut builder = builder_with_capacity_in(
                dtype,
                len,
                &vortex::buffer::BufferAllocatorRef::statically_allocated(),
            );
            for (index, value) in values.enumerate() {
                let scalar = scalar_input(value, dtype, budget).map_err(|code| (code, index))?;
                builder
                    .append_scalar(&scalar)
                    .map_err(|_| (atoms::schema_mismatch(), index))?;
            }
            Ok(builder.finish())
        }
    }
}

fn encode_float(env: Env<'_>, value: f64) -> Term<'_> {
    if value.is_nan() {
        atoms::nan().encode(env)
    } else if value == f64::INFINITY {
        atoms::infinity().encode(env)
    } else if value == f64::NEG_INFINITY {
        atoms::neg_infinity().encode(env)
    } else {
        value.encode(env)
    }
}

pub fn scalar_output<'a>(
    env: Env<'a>,
    scalar: &Scalar,
    budget: &mut usize,
    depth: usize,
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
            return Ok(binary(env, &bytes));
        }
        if ext.metadata_opt::<AnyTemporal>().is_none() {
            return Err(atoms::unsupported_type());
        }
        return scalar_output(
            env,
            &scalar.as_extension().to_storage_scalar(),
            budget,
            depth + 1,
        );
    }
    Ok(match scalar.value() {
        None => atoms::nil().encode(env),
        Some(ScalarValue::Bool(value)) => value.encode(env),
        Some(ScalarValue::Decimal(value)) => unscaled_output(env, value)?,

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
                        Ok((name, scalar_output(env, &scalar, budget, depth + 1)?))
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
                        scalar_output(env, &scalar, budget, depth + 1)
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
    if !term.is_integer() {
        return Err(atoms::schema_mismatch());
    }
    if let Ok(value) = term.decode::<i64>() {
        return Ok(i256::from(value));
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

fn unscaled_output<'a>(env: Env<'a>, value: &DecimalValue) -> Result<Term<'a>, Atom> {
    if let Some(value) = value.cast::<i128>() {
        return Ok(value.encode(env));
    }
    let DecimalValue::I256(value) = *value else {
        return Err(atoms::internal());
    };
    let value: i256 = value.into();
    let sign = u8::from(value.is_negative());
    let absolute = if sign == 1 {
        value.wrapping_neg()
    } else {
        value
    };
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
