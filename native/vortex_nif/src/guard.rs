//! A pass-through scalar function that rejects a zero integer divisor.
//!
//! The pinned upstream reports a zero divisor and `MIN / -1` with one message ("division by
//! zero or overflow"). Guarding integer divisors here makes a zero divisor fail first with a
//! distinct message, so the remaining upstream failure can only be an overflow. The guard
//! is registered in this library's sessions only; it is never persisted.

use std::cmp::Ordering;

use vortex::array::arrays::PrimitiveArray;
use vortex::array::kernel::SupportsFn;
use vortex::array::scalar_fn::{
    Arity, ChildName, EmptyOptions, ExecutionArgs, ScalarFnId, ScalarFnVTable,
};
use vortex::array::stats::{Precision, Stat, StatsProvider};
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex::dtype::DType;
use vortex::error::{VortexResult, vortex_bail};
use vortex::expr::{Expression, ScalarFnExprExt};
use vortex::mask::AllOr;
use vortex::scalar::{PValue, Scalar, ScalarValue};
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;

pub const MESSAGE: &str = "vortex_ex: integer division by zero";

#[derive(Clone)]
pub struct NonZero;

pub fn non_zero(input: Expression) -> Expression {
    NonZero.new_expr(EmptyOptions, [input])
}

fn pvalue_cmp_zero(value: &PValue) -> Ordering {
    match value {
        PValue::U8(v) => v.cmp(&0),
        PValue::U16(v) => v.cmp(&0),
        PValue::U32(v) => v.cmp(&0),
        PValue::U64(v) => v.cmp(&0),
        PValue::I8(v) => v.cmp(&0),
        PValue::I16(v) => v.cmp(&0),
        PValue::I32(v) => v.cmp(&0),
        PValue::I64(v) => v.cmp(&0),
        _ => Ordering::Equal,
    }
}

impl ScalarFnVTable for NonZero {
    type Options = EmptyOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("vortex_ex.non_zero_divisor");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        // Not part of any persisted or portable format.
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        Ok(EmptyOptions)
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child: usize) -> ChildName {
        ChildName::from("divisor")
    }

    fn return_dtype(&self, _options: &Self::Options, args: &[DType]) -> VortexResult<DType> {
        match &args[0] {
            dtype @ DType::Primitive(ptype, _) if ptype.is_int() => Ok(dtype.clone()),
            other => vortex_bail!("non_zero_divisor requires an integer, got {other}"),
        }
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Primitive(ptype, _)] if ptype.is_int())
    }

    fn execute(
        &self,
        _options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        if input.is_empty() {
            return Ok(input);
        }
        if let Some(scalar) = input.as_constant() {
            if !scalar.is_null() && *scalar == Scalar::zero_value(scalar.dtype()) {
                vortex_bail!("{MESSAGE}");
            }
            return Ok(input);
        }
        let stats = input.statistics();
        if let Precision::Exact(min) = stats.get(Stat::Min)
            && let Some(ScalarValue::Primitive(p)) = min.value()
            && pvalue_cmp_zero(p) == Ordering::Greater
        {
            return Ok(input);
        }
        if let Precision::Exact(max) = stats.get(Stat::Max)
            && let Some(ScalarValue::Primitive(p)) = max.value()
            && pvalue_cmp_zero(p) == Ordering::Less
        {
            return Ok(input);
        }
        let valid = input.validity()?.execute_mask(input.len(), ctx)?;
        if valid.all_false() {
            return Ok(input);
        }
        let prim = input.execute::<PrimitiveArray>(ctx)?;
        let has_zero = match_each_integer_ptype!(prim.ptype(), |T| {
            let slice = prim.as_slice::<T>();
            match valid.bit_buffer() {
                AllOr::All => slice.iter().any(|&v| v == 0),
                AllOr::None => false,
                AllOr::Some(bits) => bits.set_indices().any(|i| slice[i] == 0),
            }
        });
        if has_zero {
            vortex_bail!("{MESSAGE}");
        }
        Ok(prim.into_array())
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }
}
