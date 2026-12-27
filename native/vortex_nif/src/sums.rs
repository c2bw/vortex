//! Finds sums that follow from others: the sum of `x + 5` is that of `x` and 5 for each value.

use vortex::array::scalar_fn::builtin::cast::Cast;
use vortex::array::scalar_fn::builtin::get_item::GetItem;
use vortex::array::scalar_fn::builtin::literal::Literal;
use vortex::array::scalar_fn::builtin::numeric::Numeric;
use vortex::dtype::{DType, PType};
use vortex::expr::BoundExpression;
use vortex::file::VortexFile;
use vortex::scalar::{NumericOperator, Scalar};

use crate::aggregate::stored;
use crate::atoms;

/// Splits `x + 5`, `5 + x` or `x - 5` of integers into `x` and what is added to it. Returns `None`
/// unless it is certain that no row overflows, as that is an error which a sum of `x` would miss.
pub fn split(expression: &BoundExpression, file: &VortexFile) -> Option<(BoundExpression, i128)> {
    let BoundExpression::Scalar {
        scalar_fn,
        children,
        ..
    } = expression
    else {
        return None;
    };
    let operator = scalar_fn.as_opt::<Numeric>()?;
    let [left, right] = children.as_slice() else {
        return None;
    };
    let (rest, added) = match (operator, literal(left), literal(right)) {
        (NumericOperator::Add, _, Some(value)) => (left, value),
        (NumericOperator::Sub, _, Some(value)) => (left, -value),
        (NumericOperator::Add, Some(value), _) => (right, value),
        _ => return None,
    };
    let (least, most) = range(expression.dtype())?;
    let (low, high) = bounds(rest, file)?;
    (low + added >= least && high + added <= most).then(|| (rest.clone(), added))
}

fn literal(expression: &BoundExpression) -> Option<i128> {
    let BoundExpression::Scalar { scalar_fn, .. } = expression else {
        return None;
    };
    integer(scalar_fn.as_opt::<Literal>()?)
}

fn integer(value: &Scalar) -> Option<i128> {
    let value = value.as_primitive_opt()?;
    if value.ptype().is_unsigned_int() {
        value.as_::<u64>().map(i128::from)
    } else if value.ptype().is_signed_int() {
        value.as_::<i64>().map(i128::from)
    } else {
        None
    }
}

/// The smallest and the largest value of an integer type.
fn range(dtype: &DType) -> Option<(i128, i128)> {
    let DType::Primitive(ptype, _) = dtype else {
        return None;
    };
    Some(match ptype {
        PType::I8 => (i8::MIN.into(), i8::MAX.into()),
        PType::I16 => (i16::MIN.into(), i16::MAX.into()),
        PType::I32 => (i32::MIN.into(), i32::MAX.into()),
        PType::I64 => (i64::MIN.into(), i64::MAX.into()),
        PType::U8 => (0, u8::MAX.into()),
        PType::U16 => (0, u16::MAX.into()),
        PType::U32 => (0, u32::MAX.into()),
        PType::U64 => (0, u64::MAX.into()),
        _ => return None,
    })
}

/// Limits of the values of an integer expression, from its type or the footer of the file.
fn bounds(expression: &BoundExpression, file: &VortexFile) -> Option<(i128, i128)> {
    let all = range(expression.dtype())?;
    let BoundExpression::Scalar {
        scalar_fn,
        children,
        ..
    } = expression
    else {
        return Some(all);
    };
    let known = if scalar_fn.is::<Cast>() {
        children.first().and_then(|inner| bounds(inner, file))
    } else if let Some(name) = scalar_fn.as_opt::<GetItem>()
        && matches!(children.as_slice(), [BoundExpression::Root { .. }])
    {
        let value = |operation| integer(&stored(file, name.as_ref(), operation)?);
        value(atoms::min()).zip(value(atoms::max()))
    } else {
        None
    };
    // A cast fails for values outside of its type.
    Some(known.map_or(all, |(low, high)| (low.max(all.0), high.min(all.1))))
}
