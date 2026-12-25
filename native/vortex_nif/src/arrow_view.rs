use crate::request::caught;
use arrow_buffer::Buffer;
use arrow_schema::DataType;
use rustler::{Atom, Binary, Env, Resource, ResourceArc};
use vortex::array::VortexSessionExecute;
use vortex::arrow::ExecuteArrowExt;
use vortex::dtype::{DType, Nullability, PType};

use crate::{Array, atoms, local::read_error, request};

struct Values(Buffer);

#[rustler::resource_impl]
impl Resource for Values {}

#[rustler::nif(schedule = "DirtyCpu")]
fn arrow_values(
    env: Env<'_>,
    array: ResourceArc<Array>,
    max_bytes: usize,
) -> Result<Binary<'_>, Atom> {
    caught(|| {
        if !matches!(
            array.0.dtype(),
            DType::Primitive(
                PType::I64 | PType::U64 | PType::F64,
                Nullability::NonNullable
            )
        ) {
            return Err(atoms::unsupported_type());
        }
        let len = array.0.len().checked_mul(8).ok_or_else(atoms::overflow)?;
        if len > max_bytes {
            return Err(atoms::resource_limit());
        }
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let arrow = array
            .0
            .clone()
            .execute_arrow(None, &mut ctx)
            .map_err(read_error)?;
        if !matches!(
            arrow.data_type(),
            DataType::Int64 | DataType::UInt64 | DataType::Float64
        ) || arrow.null_count() != 0
        {
            return Err(atoms::unsupported_type());
        }
        let data = arrow.to_data();
        let start = data.offset().checked_mul(8).ok_or_else(atoms::overflow)?;
        let buffer = data.buffers().first().ok_or_else(atoms::internal)?;
        if start > buffer.len() || len > buffer.len() - start {
            return Err(atoms::internal());
        }
        let owner = ResourceArc::new(Values(buffer.slice_with_length(start, len)));
        Ok(owner.make_binary(env, |values| values.0.as_slice()))
    })
}
