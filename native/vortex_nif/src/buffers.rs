//! Fixed-width columns as raw binaries.

use crate::request::guarded;
use rustler::{Atom, Binary, Encoder, Env, NewBinary, ResourceArc, Term};
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex::array::arrays::{BoolArray, ExtensionArray, FixedSizeListArray, PrimitiveArray};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::buffer::{Alignment, BitBuffer, ByteBuffer};
use vortex::dtype::{DType, Nullability};
use vortex::error::VortexResult;
use vortex::mask::Mask;
use vortex::temporal::datetime::AnyTemporal;

use crate::local::read_error;
use crate::{Array, atoms, convert, request};

/// Bytes per element and elements per row of a supported dtype. Booleans take one byte.
fn layout(dtype: &DType) -> Option<(usize, usize)> {
    match dtype {
        DType::Bool(_) => Some((1, 1)),
        DType::Primitive(ptype, _) => Some((ptype.byte_width(), 1)),
        DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some() => {
            layout(ext.storage_dtype())
        }
        DType::FixedSizeList(child, size, _) => match child.as_ref() {
            DType::FixedSizeList(..) => None,
            child => Some((layout(child)?.0, *size as usize)),
        },
        _ => None,
    }
}

/// The bytes of a column's elements and which of them are valid.
struct Column {
    data: ByteBuffer,
    valid: Mask,
}

fn column(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Column> {
    let len = array.len();
    let valid = array.validity()?.execute_mask(len, ctx)?;
    Ok(match array.execute::<Canonical>(ctx)? {
        Canonical::Bool(array) => Column {
            data: array.to_bit_buffer().iter().map(u8::from).collect(),
            valid,
        },
        Canonical::Primitive(array) => Column {
            data: array.into_data_parts().buffer.to_host_sync(),
            valid,
        },
        Canonical::Extension(array) => Column {
            data: column(array.storage_array().clone(), ctx)?.data,
            valid,
        },
        Canonical::FixedSizeList(array) => {
            let size = array.list_size() as usize;
            let elements = column(array.elements().clone(), ctx)?;
            let valid = if valid.all_true() {
                elements.valid
            } else {
                Mask::from_iter(
                    (0..len * size)
                        .map(|index| valid.value(index / size) && elements.valid.value(index)),
                )
            };
            Column {
                data: elements.data,
                valid,
            }
        }
        _ => vortex::error::vortex_bail!("not a fixed-width column"),
    })
}

/// Copies fixed-width columns of one dtype into one binary, row by row, together with a byte
/// per element that is 1 for a value and 0 for a null, or nil if there are no nulls. `fill`
/// holds the bytes that stand in for a null.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_buffer<'a>(
    env: Env<'a>,
    arrays: Vec<ResourceArc<Array>>,
    fill: Option<Binary<'a>>,
    limits: (usize, usize),
) -> Term<'a> {
    guarded(env, || {
        export(env, &arrays, fill.as_ref().map(Binary::as_slice), limits)
    })
}

type Exported<'a> = (Term<'a>, Option<Term<'a>>);

fn export<'a>(
    env: Env<'a>,
    arrays: &[ResourceArc<Array>],
    fill: Option<&[u8]>,
    limits: (usize, usize),
) -> Result<Exported<'a>, Atom> {
    let first = &arrays.first().ok_or_else(atoms::schema_mismatch)?.0;
    let rows = first.len();
    let (width, per_row) = layout(first.dtype()).ok_or_else(atoms::unsupported_type)?;
    if arrays
        .iter()
        .any(|array| array.0.len() != rows || !array.0.dtype().eq_ignore_nullability(first.dtype()))
        || fill.is_some_and(|fill| fill.len() != width)
    {
        return Err(atoms::schema_mismatch());
    }
    if arrays.len() > 1 && per_row != 1 {
        return Err(atoms::unsupported_type());
    }
    let elements = rows
        .checked_mul(per_row)
        .and_then(|elements| elements.checked_mul(arrays.len()))
        .ok_or_else(atoms::resource_limit)?;
    let size = elements
        .checked_mul(width)
        .ok_or_else(atoms::resource_limit)?;
    if rows > limits.0 || size > limits.1 {
        return Err(atoms::resource_limit());
    }

    let mut ctx = request::executor()?.session.create_execution_ctx();
    let columns = arrays
        .iter()
        .map(|array| column(array.0.clone(), &mut ctx))
        .collect::<VortexResult<Vec<_>>>()
        .map_err(read_error)?;
    if columns
        .iter()
        .any(|column| column.data.len() != rows * per_row * width)
    {
        return Err(atoms::internal());
    }

    let mut data = NewBinary::new(env, size);
    let nulls = columns.iter().any(|column| !column.valid.all_true());
    let mut validity = nulls.then(|| NewBinary::new(env, elements));
    let stride = columns.len();
    for (position, column) in columns.iter().enumerate() {
        let target = data.as_mut_slice();
        if stride == 1 {
            target.copy_from_slice(column.data.as_slice());
        } else {
            for (row, value) in column.data.as_slice().chunks_exact(width).enumerate() {
                let start = (row * stride + position) * width;
                target[start..start + width].copy_from_slice(value);
            }
        }
        let Some(validity) = &mut validity else {
            continue;
        };
        let validity = validity.as_mut_slice();
        for (row, valid) in column.valid.to_bit_buffer().iter().enumerate() {
            let index = row * stride + position;
            validity[index] = u8::from(valid);
            if !valid {
                // Whatever the column stored below a null must not leak out.
                let value = &mut target[index * width..(index + 1) * width];
                match fill {
                    Some(fill) => value.copy_from_slice(fill),
                    None => value.fill(0),
                }
            }
        }
    }
    Ok((data.into(), validity.map(Into::into)))
}

/// Builds a fixed-width column from native-endian values and an optional byte per element that
/// is 0 for a null.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_from_buffer<'a>(
    env: Env<'a>,
    data: Binary<'a>,
    validity: Option<Binary<'a>>,
    dtype: Term<'a>,
) -> Term<'a> {
    convert::dtype(dtype)
        .and_then(|dtype| import(&data, validity.as_ref().map(Binary::as_slice), &dtype))
        .map(|array| ResourceArc::new(Array::new(array)))
        .encode(env)
}

fn import(data: &[u8], validity: Option<&[u8]>, dtype: &DType) -> Result<ArrayRef, Atom> {
    let (width, per_row) = layout(dtype).ok_or_else(atoms::unsupported_type)?;
    if data.len() > convert::MAX_INPUT_BYTES {
        return Err(atoms::resource_limit());
    }
    let elements = data.len() / width;
    if !data.len().is_multiple_of(width * per_row)
        || validity.is_some_and(|validity| validity.len() != elements)
    {
        return Err(atoms::schema_mismatch());
    }
    let valid = validity.map_or_else(
        || Mask::new_true(elements),
        |validity| Mask::from_iter(validity.iter().map(|byte| *byte != 0)),
    );
    build(data, valid, dtype).map_err(|_| atoms::schema_mismatch())
}

fn build(data: &[u8], valid: Mask, dtype: &DType) -> VortexResult<ArrayRef> {
    let nullability = dtype.nullability();
    if let DType::FixedSizeList(child, size, _) = dtype {
        let rows = valid.len() / *size as usize;
        let elements = build(data, valid, child)?;
        let validity = Validity::from(nullability);
        return Ok(FixedSizeListArray::try_new(elements, *size, validity, rows)?.into_array());
    }
    if nullability == Nullability::NonNullable && !valid.all_true() {
        vortex::error::vortex_bail!("nulls in a required column");
    }
    Ok(match dtype {
        DType::Bool(_) => {
            if data.iter().any(|byte| *byte > 1) {
                vortex::error::vortex_bail!("booleans are 0 or 1");
            }
            let bits = BitBuffer::from_iter(data.iter().map(|byte| *byte == 1));
            BoolArray::try_new(bits, Validity::from_mask(valid, nullability))?.into_array()
        }
        DType::Extension(ext) => {
            ExtensionArray::try_new(ext.clone(), build(data, valid, ext.storage_dtype())?)?
                .into_array()
        }
        DType::Primitive(ptype, _) => PrimitiveArray::from_byte_buffer(
            ByteBuffer::copy_from_aligned(data, Alignment::new(ptype.byte_width())),
            *ptype,
            Validity::from_mask(valid, nullability),
        )
        .into_array(),
        _ => vortex::error::vortex_bail!("not a fixed-width column"),
    })
}
