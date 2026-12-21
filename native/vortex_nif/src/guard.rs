//! A pass-through scalar function that rejects a zero integer divisor.
//!
//! The pinned upstream reports a zero divisor and `MIN / -1` with one message ("division by
//! zero or overflow"). Guarding integer divisors here makes a zero divisor fail first with a
//! distinct message, so the remaining upstream failure can only be an overflow. The guard
//! is registered in this library's sessions only; it is never persisted.

use vortex::array::arrays::BoolArray;
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::kernel::SupportsFn;
use vortex::array::scalar_fn::{
    Arity, ChildName, EmptyOptions, ExecutionArgs, ScalarFnId, ScalarFnVTable,
};
use vortex::array::{ArrayRef, ExecutionCtx};
use vortex::dtype::DType;
use vortex::error::{VortexResult, vortex_bail};
use vortex::expr::{self, ArrayExprExt, Expression, ScalarFnExprExt};
use vortex::scalar::Scalar;
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;

pub const MESSAGE: &str = "vortex_ex: integer division by zero";

#[derive(Clone)]
pub struct NonZero;

pub fn non_zero(input: Expression) -> Expression {
    NonZero.new_expr(EmptyOptions, [input])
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
        if let Some(scalar) = input.as_constant() {
            if !scalar.is_null() && *scalar == Scalar::zero_value(scalar.dtype()) {
                vortex_bail!("{MESSAGE}");
            }
            return Ok(input);
        }
        let zero = Scalar::zero_value(&input.dtype().as_nonnullable());
        let test = expr::eq(expr::root(), expr::lit(zero)).bind(input.dtype())?;
        let matches = input
            .clone()
            .apply_bound(&test)?
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)?;
        if matches.true_count() > 0 {
            vortex_bail!("{MESSAGE}");
        }
        Ok(input)
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }
}
