//! Scalar functions that the pinned upstream lacks: parts and buckets of dates and times,
//! rounding, remainders and a few text functions.
//!
//! Like the divisor guard, they exist in this library's sessions only and are never persisted.

use std::fmt;
use std::hash::{Hash, Hasher};

use regex::bytes::{Regex, RegexBuilder};
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::{
    BoolArray, ConstantArray, Dict, DictArray, ExtensionArray, PrimitiveArray, VarBinViewArray,
};
use vortex::array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex::array::kernel::SupportsFn;
use vortex::array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex::array::validity::Validity;
use vortex::array::{
    ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype, match_each_signed_integer_ptype,
};
use vortex::buffer::{BitBuffer, Buffer, ByteBuffer};
use vortex::dtype::half::f16;
use vortex::dtype::{DType, NativePType, Nullability, PType};
use vortex::error::{VortexResult, vortex_bail, vortex_err};
use vortex::expr::{Expression, ScalarFnExprExt};
use vortex::mask::Mask;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;
use vortex::temporal::datetime::{AnyTemporal, Date, TemporalMetadata, TimeUnit};

const OVERFLOW: &str = "integer overflow in checked abs";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Part {
    Year,
    Quarter,
    Month,
    Day,
    Weekday,
    Hour,
    Minute,
    Second,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Period {
    Week,
    Month,
    Quarter,
    Year,
}

/// A compiled pattern, compared by its text.
#[derive(Clone, Debug)]
pub struct Pattern(Regex);

impl Pattern {
    pub fn new(pattern: &str) -> Option<Self> {
        RegexBuilder::new(pattern)
            .size_limit(2 * 1024 * 1024)
            .build()
            .ok()
            .map(Self)
    }
}

impl PartialEq for Pattern {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_str() == other.0.as_str()
    }
}

impl Eq for Pattern {}

impl Hash for Pattern {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.as_str().hash(state);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Function {
    /// A part of a date or of a time of day.
    Part(Part),
    /// The first day of the period around a date.
    StartOf(Period),
    /// Rounds a timestamp down to a multiple of some seconds since its local midnight. The
    /// second argument, if any, is its local time, which gives the offset from UTC.
    Bucket(i64),
    Round(u8),
    Floor,
    Ceil,
    Abs,
    Remainder,
    /// Divides an `i64` by a constant of at least 2, which cannot fail. It truncates.
    Divide(i64),
    Upper,
    Trim,
    Concat,
    Matches(Pattern),
}

impl fmt::Display for Function {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl Function {
    pub fn call(self, args: impl IntoIterator<Item = Expression>) -> Expression {
        Call.new_expr(self, args)
    }
}

#[derive(Clone)]
pub struct Call;

fn temporal(dtype: &DType) -> Option<TemporalMetadata<'_>> {
    dtype.as_extension_opt()?.metadata_opt::<AnyTemporal>()
}

fn nullability(args: &[DType]) -> Nullability {
    args.iter().fold(Nullability::NonNullable, |all, dtype| {
        all | dtype.nullability()
    })
}

impl ScalarFnVTable for Call {
    type Options = Function;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("vortex_ex.function");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("this function has no serialized form")
    }

    fn arity(&self, function: &Self::Options) -> Arity {
        match function {
            Function::Bucket(_) => Arity::Variadic {
                min: 1,
                max: Some(2),
            },
            Function::Remainder => Arity::Exact(2),
            Function::Concat => Arity::Variadic { min: 1, max: None },
            _ => Arity::Exact(1),
        }
    }

    fn child_name(&self, _function: &Self::Options, _child: usize) -> ChildName {
        ChildName::from("input")
    }

    fn return_dtype(&self, function: &Self::Options, args: &[DType]) -> VortexResult<DType> {
        let nullable = nullability(args);
        let first = args
            .first()
            .ok_or_else(|| vortex_err!("a function needs an argument"))?;
        let result = match (function, temporal(first)) {
            (
                Function::Part(Part::Hour | Part::Minute | Part::Second),
                Some(TemporalMetadata::Time(_)),
            ) => Some(DType::Primitive(PType::I64, nullable)),
            (
                Function::Part(
                    Part::Year | Part::Quarter | Part::Month | Part::Day | Part::Weekday,
                ),
                Some(TemporalMetadata::Date(TimeUnit::Days)),
            ) => Some(DType::Primitive(PType::I64, nullable)),
            (Function::StartOf(_), Some(TemporalMetadata::Date(TimeUnit::Days))) => Some(
                DType::Extension(Date::try_new(TimeUnit::Days, nullable)?.erased()),
            ),
            (Function::Bucket(_), Some(TemporalMetadata::Timestamp(..))) => Some(first.clone()),
            (Function::Round(_) | Function::Floor | Function::Ceil, None) if first.is_float() => {
                Some(first.clone())
            }
            (Function::Abs, None) if first.is_float() || first.is_int() => Some(first.clone()),
            (Function::Divide(2..), None) if matches!(first, DType::Primitive(PType::I64, _)) => {
                Some(first.clone())
            }
            (Function::Remainder, None)
                if first.is_int() && args.len() == 2 && first.eq_ignore_nullability(&args[1]) =>
            {
                Some(first.with_nullability(nullable))
            }
            (Function::Upper | Function::Trim | Function::Concat, None)
                if args.iter().all(|dtype| matches!(dtype, DType::Utf8(_))) =>
            {
                Some(DType::Utf8(nullable))
            }
            (Function::Matches(_), None) if matches!(first, DType::Utf8(_)) => {
                Some(DType::Bool(nullable))
            }
            _ => None,
        };
        result.ok_or_else(|| vortex_err!("{function} does not take {first}"))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        function: &Self::Options,
        args: &[DType],
    ) -> bool {
        self.return_dtype(function, args).is_ok()
    }

    fn execute(
        &self,
        function: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let inputs = (0..args.num_inputs())
            .map(|index| args.get(index))
            .collect::<VortexResult<Vec<_>>>()?;
        let dtypes: Vec<DType> = inputs.iter().map(|input| input.dtype().clone()).collect();
        let dtype = self.return_dtype(function, &dtypes)?;
        let rows = args.row_count();

        // O(1) identity for unsigned integer Abs — avoid even computing validity mask.
        if *function == Function::Abs
            && matches!(dtype, DType::Primitive(ptype, _) if ptype.is_unsigned_int())
        {
            return inputs
                .into_iter()
                .next()
                .ok_or_else(|| vortex_err!("missing input"));
        }

        // Fast paths for constant and Dict-encoded text/regex functions before computing full validity.
        match function {
            Function::Matches(pattern) => {
                if let Some(scalar) = inputs[0].as_constant() {
                    let value = match scalar.as_utf8().value() {
                        None => Scalar::null(dtype),
                        Some(text) => Scalar::bool(
                            pattern.0.is_match(text.as_str().as_bytes()),
                            dtype.nullability(),
                        ),
                    };
                    return Ok(ConstantArray::new(value, rows).into_array());
                }
                if let Some(dict) = inputs[0].as_opt::<Dict>()
                    && dict.values().len() < rows
                {
                    let values = dict.values().clone();
                    let val_valid = values.validity()?.execute_mask(values.len(), ctx)?;
                    let val_dtype = DType::Bool(values.dtype().nullability());
                    let matched = matches_varbinview(values, pattern, &val_valid, val_dtype, ctx)?;
                    return DictArray::try_new(dict.codes().clone(), matched)
                        .map(IntoArray::into_array);
                }
            }
            Function::Upper | Function::Trim => {
                if let Some(scalar) = inputs[0].as_constant() {
                    let value = match scalar.as_utf8().value() {
                        None => Scalar::null(dtype),
                        Some(text) => {
                            let s = text.as_str();

                            if *function == Function::Trim {
                                Scalar::utf8(s.trim(), dtype.nullability())
                            } else {
                                Scalar::utf8(s.to_uppercase(), dtype.nullability())
                            }
                        }
                    };
                    return Ok(ConstantArray::new(value, rows).into_array());
                }
                if let Some(dict) = inputs[0].as_opt::<Dict>()
                    && dict.values().len() < rows
                {
                    let values = dict.values().clone();
                    let val_valid = values.validity()?.execute_mask(values.len(), ctx)?;
                    let val_dtype = values.dtype().clone();
                    let transformed = text_single(function, values, val_dtype, &val_valid, ctx)?;
                    return DictArray::try_new(dict.codes().clone(), transformed)
                        .map(IntoArray::into_array);
                }
            }
            _ => {}
        }

        let mut valid = Mask::new_true(rows);
        for input in &inputs {
            if input.dtype().is_nullable() {
                valid = &valid & &input.validity()?.execute_mask(rows, ctx)?;
            }
        }
        match function {
            Function::Upper | Function::Trim => {
                let input = inputs
                    .into_iter()
                    .next()
                    .ok_or_else(|| vortex_err!("missing input"))?;
                text_single(function, input, dtype, &valid, ctx)
            }
            Function::Concat => concat_text(inputs, dtype, &valid, ctx),
            Function::Matches(pattern) => {
                let input = inputs
                    .into_iter()
                    .next()
                    .ok_or_else(|| vortex_err!("missing input"))?;
                matches_varbinview(input, pattern, &valid, dtype, ctx)
            }
            Function::Bucket(seconds) => bucket(*seconds, inputs, &dtype, valid, ctx),
            Function::Part(part) => {
                let unit = match temporal(&dtypes[0]) {
                    Some(TemporalMetadata::Time(unit)) => *unit,
                    _ => TimeUnit::Seconds,
                };
                let input = storage(inputs[0].clone(), ctx)?;
                let values = part_values(&input, &valid, *part, unit);
                Ok(primitive(values, valid, &dtype))
            }
            Function::StartOf(period) => {
                let input = storage(inputs[0].clone(), ctx)?;
                let values = start_of_values(&input, &valid, *period);
                let ext = dtype
                    .as_extension_opt()
                    .ok_or_else(|| vortex_err!("expected a date"))?;
                ExtensionArray::try_new(ext.clone(), primitive(values, valid, &dtype))
                    .map(IntoArray::into_array)
            }
            Function::Round(_) | Function::Floor | Function::Ceil | Function::Abs
                if dtype.is_float() =>
            {
                let input = inputs[0].clone().execute::<PrimitiveArray>(ctx)?;
                float_unary(&input, function, valid, &dtype)
            }
            Function::Abs => {
                let input = inputs[0].clone().execute::<PrimitiveArray>(ctx)?;
                let all = valid.all_true();
                match_each_signed_integer_ptype!(input.ptype(), |T| {
                    let mut overflow = false;
                    let slice = input.as_slice::<T>();
                    let values: Buffer<T> = if all {
                        slice
                            .iter()
                            .map(|&value| {
                                value.checked_abs().unwrap_or_else(|| {
                                    overflow = true;
                                    0
                                })
                            })
                            .collect()
                    } else {
                        slice
                            .iter()
                            .enumerate()
                            .map(|(row, &value)| {
                                value.checked_abs().unwrap_or_else(|| {
                                    overflow |= valid.value(row);
                                    0
                                })
                            })
                            .collect()
                    };
                    if overflow {
                        vortex_bail!("{OVERFLOW}");
                    }
                    Ok(primitive(values, valid, &dtype))
                })
            }
            Function::Divide(divisor) => {
                if let Some(value) = inputs[0].as_constant() {
                    let value = match value.as_primitive().typed_value::<i64>() {
                        Some(value) => Scalar::primitive(value / divisor, dtype.nullability()),
                        None => Scalar::null(dtype),
                    };
                    return Ok(ConstantArray::new(value, rows).into_array());
                }
                let input = inputs[0].clone().execute::<PrimitiveArray>(ctx)?;
                let divide = Divide::by(*divisor);
                let values = input.as_slice::<i64>().iter();
                let values: Buffer<i64> = values.map(|&value| divide.of(value)).collect();
                Ok(primitive(values, valid, &dtype))
            }
            Function::Remainder => remainder(inputs, &dtype, valid, ctx),
            _ => vortex_bail!("unsupported input"),
        }
    }

    fn is_strict(&self, _function: &Self::Options) -> bool {
        true
    }
}

/// Division by a constant as a multiplication, which takes a fraction of the time.
///
/// For `2^(s-1) < d <= 2^s` and `m = ceil(2^(63+s) / d)`, `n / d` is `(n * m) >> (63+s)` for all
/// `n` below `2^63`, and `m` fits 64 bits.
struct Divide {
    divisor: i64,
    factor: u64,
    shift: u32,
}

impl Divide {
    fn by(divisor: i64) -> Self {
        debug_assert!(divisor >= 2);
        let bits = 64 - (divisor as u64 - 1).leading_zeros();
        Self {
            divisor,
            factor: (1u128 << (63 + bits)).div_ceil(divisor as u128) as u64,
            shift: bits - 1,
        }
    }

    #[inline(always)]
    fn of(&self, value: i64) -> i64 {
        if value == i64::MIN {
            return value / self.divisor;
        }
        let high = (u128::from(value.unsigned_abs()) * u128::from(self.factor)) >> 64;
        let quotient = (high as u64 >> self.shift) as i64;
        if value < 0 { -quotient } else { quotient }
    }
}

fn matches_varbinview(
    input: ArrayRef,
    pattern: &Pattern,
    valid: &Mask,
    dtype: DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let rows = valid.len();
    let input = input.execute::<VarBinViewArray>(ctx)?;
    let views = input.resolved_views();
    let bits = if valid.all_true() {
        BitBuffer::collect_bool(rows, |row| pattern.0.is_match(views.bytes(row)))
    } else {
        BitBuffer::collect_bool(rows, |row| {
            valid.value(row) && pattern.0.is_match(views.bytes(row))
        })
    };
    BoolArray::try_new(
        bits,
        Validity::from_mask(valid.clone(), dtype.nullability()),
    )
    .map(IntoArray::into_array)
}

fn float_unary(
    input: &PrimitiveArray,
    function: &Function,
    valid: Mask,
    dtype: &DType,
) -> VortexResult<ArrayRef> {
    match input.ptype() {
        PType::F64 => {
            let slice = input.as_slice::<f64>();
            let values: Buffer<f64> = match *function {
                Function::Floor => slice.iter().map(|&v| v.floor()).collect(),
                Function::Ceil => slice.iter().map(|&v| v.ceil()).collect(),
                Function::Abs => slice.iter().map(|&v| v.abs()).collect(),
                Function::Round(0) => slice.iter().map(|&v| v.round()).collect(),
                Function::Round(digits) => {
                    let power = 10f64.powi(i32::from(digits));
                    slice.iter().map(|&v| round_with_power(v, power)).collect()
                }
                _ => slice.iter().copied().collect(),
            };
            Ok(primitive(values, valid, dtype))
        }
        PType::F32 => {
            let slice = input.as_slice::<f32>();
            let values: Buffer<f32> = match *function {
                Function::Floor => slice.iter().map(|&v| v.floor()).collect(),
                Function::Ceil => slice.iter().map(|&v| v.ceil()).collect(),
                Function::Abs => slice.iter().map(|&v| v.abs()).collect(),
                Function::Round(0) => slice.iter().map(|&v| v.round()).collect(),
                Function::Round(digits) => {
                    let power = 10f64.powi(i32::from(digits));
                    slice
                        .iter()
                        .map(|&v| round_with_power(f64::from(v), power) as f32)
                        .collect()
                }
                _ => slice.iter().copied().collect(),
            };
            Ok(primitive(values, valid, dtype))
        }
        PType::F16 => {
            let slice = input.as_slice::<f16>();
            let values: Buffer<f16> = match *function {
                Function::Floor => slice
                    .iter()
                    .map(|&v| f16::from_f64(v.to_f64().floor()))
                    .collect(),
                Function::Ceil => slice
                    .iter()
                    .map(|&v| f16::from_f64(v.to_f64().ceil()))
                    .collect(),
                Function::Abs => slice
                    .iter()
                    .map(|&v| f16::from_f64(v.to_f64().abs()))
                    .collect(),
                Function::Round(0) => slice
                    .iter()
                    .map(|&v| f16::from_f64(v.to_f64().round()))
                    .collect(),
                Function::Round(digits) => {
                    let power = 10f64.powi(i32::from(digits));
                    slice
                        .iter()
                        .map(|&v| f16::from_f64(round_with_power(v.to_f64(), power)))
                        .collect()
                }
                _ => slice.iter().copied().collect(),
            };
            Ok(primitive(values, valid, dtype))
        }
        _ => vortex_bail!("expected a float array"),
    }
}

fn remainder(
    inputs: Vec<ArrayRef>,
    dtype: &DType,
    valid: Mask,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let rows = valid.len();
    let DType::Primitive(ptype, _) = dtype else {
        vortex_bail!("expected an integer array");
    };
    if valid.all_false() {
        return Ok(ConstantArray::new(Scalar::null(dtype.clone()), rows).into_array());
    }
    let lhs_const = inputs[0].as_constant();
    let rhs_const = inputs[1].as_constant();
    if let Some(rhs_scalar) = rhs_const {
        if let Some(lhs_scalar) = lhs_const {
            return match_each_integer_ptype!(*ptype, |T| {
                let r = rhs_scalar
                    .as_primitive()
                    .typed_value::<T>()
                    .ok_or_else(|| vortex_err!("missing scalar"))?;
                if r == 0 {
                    vortex_bail!("{}", crate::guard::MESSAGE);
                }
                let l = lhs_scalar
                    .as_primitive()
                    .typed_value::<T>()
                    .ok_or_else(|| vortex_err!("missing scalar"))?;
                let out = Scalar::primitive(l.wrapping_rem(r), dtype.nullability());
                Ok(ConstantArray::new(out, rows).into_array())
            });
        }
        let left = inputs[0].clone().execute::<PrimitiveArray>(ctx)?;
        return match_each_integer_ptype!(left.ptype(), |T| {
            let r = rhs_scalar
                .as_primitive()
                .typed_value::<T>()
                .ok_or_else(|| vortex_err!("missing scalar"))?;
            if r == 0 {
                // `valid` is not all_false (checked above), so at least one row divides by zero.
                vortex_bail!("{}", crate::guard::MESSAGE);
            }
            let values: Buffer<T> = left
                .as_slice::<T>()
                .iter()
                .map(|&l| l.wrapping_rem(r))
                .collect();
            Ok(primitive(values, valid, dtype))
        });
    }
    if let Some(lhs_scalar) = lhs_const {
        let right = inputs[1].clone().execute::<PrimitiveArray>(ctx)?;
        let all = valid.all_true();
        return match_each_integer_ptype!(right.ptype(), |T| {
            let l = lhs_scalar
                .as_primitive()
                .typed_value::<T>()
                .ok_or_else(|| vortex_err!("missing scalar"))?;
            let mut zero = false;
            let slice = right.as_slice::<T>();
            let values: Buffer<T> = if all {
                slice
                    .iter()
                    .map(|&r| {
                        if r == 0 {
                            zero = true;
                            0
                        } else {
                            l.wrapping_rem(r)
                        }
                    })
                    .collect()
            } else {
                slice
                    .iter()
                    .enumerate()
                    .map(|(row, &r)| {
                        if r == 0 {
                            zero |= valid.value(row);
                            0
                        } else {
                            l.wrapping_rem(r)
                        }
                    })
                    .collect()
            };
            if zero {
                vortex_bail!("{}", crate::guard::MESSAGE);
            }
            Ok(primitive(values, valid, dtype))
        });
    }
    let left = inputs[0].clone().execute::<PrimitiveArray>(ctx)?;
    let right = inputs[1].clone().execute::<PrimitiveArray>(ctx)?;
    let all = valid.all_true();
    match_each_integer_ptype!(left.ptype(), |T| {
        let mut zero = false;
        let lslice = left.as_slice::<T>();
        let rslice = right.as_slice::<T>();
        let values: Buffer<T> = if all {
            lslice
                .iter()
                .zip(rslice)
                .map(|(&l, &r)| {
                    if r == 0 {
                        zero = true;
                        0
                    } else {
                        // MIN rem -1 is zero.
                        l.wrapping_rem(r)
                    }
                })
                .collect()
        } else {
            lslice
                .iter()
                .zip(rslice)
                .enumerate()
                .map(|(row, (&l, &r))| {
                    if r == 0 {
                        zero |= valid.value(row);
                        0
                    } else {
                        l.wrapping_rem(r)
                    }
                })
                .collect()
        };
        if zero {
            vortex_bail!("{}", crate::guard::MESSAGE);
        }
        Ok(primitive(values, valid, dtype))
    })
}

/// Rounds the exact value of a float half away from zero using precomputed `power = 10^digits`.
#[inline]
fn round_with_power(value: f64, power: f64) -> f64 {
    let scaled = value * power;
    // Beyond 2^52 a float has no fraction left.
    if !scaled.is_finite() || scaled.abs() >= 4_503_599_627_370_496.0 {
        return value;
    }
    let rounded = if (scaled - scaled.trunc()).abs() == 0.5 {
        // The product may itself be rounded to a tie; its error tells which side it is on.
        let error = value.mul_add(power, -scaled) * scaled.signum();
        if error < 0.0 {
            scaled.trunc()
        } else {
            scaled.round()
        }
    } else {
        scaled.round()
    };
    rounded / power
}

#[cfg(test)]
fn round_exact(value: f64, digits: u8) -> f64 {
    if digits == 0 {
        return value.round();
    }
    round_with_power(value, 10f64.powi(i32::from(digits)))
}

fn primitive<T: NativePType>(values: Buffer<T>, valid: Mask, dtype: &DType) -> ArrayRef {
    PrimitiveArray::new(values, Validity::from_mask(valid, dtype.nullability())).into_array()
}

/// The integers behind a date, time or timestamp.
fn storage(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<PrimitiveArray> {
    array
        .execute::<ExtensionArray>(ctx)?
        .storage_array()
        .clone()
        .execute::<PrimitiveArray>(ctx)
}

/// Maps the valid values; a value under a null may be anything.
#[allow(clippy::unnecessary_cast)]
fn integers<T: Default>(array: &PrimitiveArray, valid: &Mask, map: impl Fn(i64) -> T) -> Buffer<T> {
    if valid.all_true() {
        match_each_integer_ptype!(array.ptype(), |S| {
            array
                .as_slice::<S>()
                .iter()
                .map(|&value| map(value as i64))
                .collect()
        })
    } else {
        match_each_integer_ptype!(array.ptype(), |S| {
            array
                .as_slice::<S>()
                .iter()
                .enumerate()
                .map(|(row, &value)| {
                    if valid.value(row) {
                        map(value as i64)
                    } else {
                        T::default()
                    }
                })
                .collect()
        })
    }
}

fn part_values(input: &PrimitiveArray, valid: &Mask, part: Part, unit: TimeUnit) -> Buffer<i64> {
    match part {
        Part::Year => integers(input, valid, |v| civil(v).0),
        Part::Quarter => integers(input, valid, |v| (civil(v).1 + 2) / 3),
        Part::Month => integers(input, valid, |v| civil(v).1),
        Part::Day => integers(input, valid, |v| civil(v).2),
        Part::Weekday => integers(input, valid, |v| weekday(v) + 1),
        Part::Hour => match unit {
            TimeUnit::Nanoseconds => integers(input, valid, |v| v / 3_600_000_000_000),
            TimeUnit::Microseconds => integers(input, valid, |v| v / 3_600_000_000),
            TimeUnit::Milliseconds => integers(input, valid, |v| v / 3_600_000),
            TimeUnit::Seconds | TimeUnit::Days => integers(input, valid, |v| v / 3_600),
        },
        Part::Minute => match unit {
            TimeUnit::Nanoseconds => integers(input, valid, |v| (v / 60_000_000_000) % 60),
            TimeUnit::Microseconds => integers(input, valid, |v| (v / 60_000_000) % 60),
            TimeUnit::Milliseconds => integers(input, valid, |v| (v / 60_000) % 60),
            TimeUnit::Seconds | TimeUnit::Days => integers(input, valid, |v| (v / 60) % 60),
        },
        Part::Second => match unit {
            TimeUnit::Nanoseconds => integers(input, valid, |v| (v / 1_000_000_000) % 60),
            TimeUnit::Microseconds => integers(input, valid, |v| (v / 1_000_000) % 60),
            TimeUnit::Milliseconds => integers(input, valid, |v| (v / 1_000) % 60),
            TimeUnit::Seconds | TimeUnit::Days => integers(input, valid, |v| v % 60),
        },
    }
}

fn start_of_values(input: &PrimitiveArray, valid: &Mask, period: Period) -> Buffer<i32> {
    match period {
        Period::Week => integers(input, valid, |days| (days - weekday(days)) as i32),
        Period::Month => integers(input, valid, |days| {
            let (_, _, day) = civil(days);
            (days - (day - 1)) as i32
        }),
        Period::Quarter => integers(input, valid, |days| Period::Quarter.start(days) as i32),
        Period::Year => integers(input, valid, |days| Period::Year.start(days) as i32),
    }
}

fn units_per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Nanoseconds => 1_000_000_000,
        TimeUnit::Microseconds => 1_000_000,
        TimeUnit::Milliseconds => 1_000,
        TimeUnit::Seconds | TimeUnit::Days => 1,
    }
}

fn bucket(
    seconds: i64,
    inputs: Vec<ArrayRef>,
    dtype: &DType,
    valid: Mask,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let Some(TemporalMetadata::Timestamp(unit, _)) = temporal(dtype) else {
        vortex_bail!("expected a timestamp");
    };
    let step = seconds * units_per_second(*unit);
    let instants = storage(inputs[0].clone(), ctx)?;
    let local = inputs
        .get(1)
        .map(|local| storage(local.clone(), ctx))
        .transpose()?;
    let instants = instants.as_slice::<i64>();
    let values: Buffer<i64> = match &local {
        None => instants
            .iter()
            .map(|at| at.saturating_sub(at.rem_euclid(step)))
            .collect(),
        Some(local) => instants
            .iter()
            .zip(local.as_slice::<i64>())
            .map(|(at, local)| at.saturating_sub(local.rem_euclid(step)))
            .collect(),
    };
    let ext = dtype
        .as_extension_opt()
        .ok_or_else(|| vortex_err!("expected a timestamp"))?;
    ExtensionArray::try_new(ext.clone(), primitive(values, valid, dtype)).map(IntoArray::into_array)
}

/// Year, month and day of a day count from 1970-01-01 in the proleptic Gregorian calendar.
#[inline]
fn civil(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    // Months count from March, so that the leap day is the last day of a year.
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// The day of the year of the first of a month.
#[inline]
fn days_before(year: i64, month: i64) -> i64 {
    const DAYS: [i64; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let leap = year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0);
    DAYS[(month - 1) as usize] + i64::from(leap && month > 2)
}

/// Days since the last Monday; 1970-01-01 was a Thursday.
#[inline]
fn weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7)
}

impl Period {
    #[inline]
    fn start(self, days: i64) -> i64 {
        if self == Self::Week {
            return days - weekday(days);
        }
        let (year, month, day) = civil(days);
        let first = match self {
            Self::Week | Self::Month => month,
            Self::Quarter => (month - 1) / 3 * 3 + 1,
            Self::Year => 1,
        };
        days - (day - 1) - (days_before(year, month) - days_before(year, first))
    }
}

fn text_single(
    function: &Function,
    input: ArrayRef,
    dtype: DType,
    valid: &Mask,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let rows = valid.len();
    let input = input.execute::<VarBinViewArray>(ctx)?;
    let views = input.resolved_views();
    let mut builder = VarBinViewBuilder::with_capacity_in(dtype, rows, ctx.allocator().clone());
    let all = valid.all_true();
    match function {
        Function::Trim => {
            for row in 0..rows {
                if !all && !valid.value(row) {
                    builder.append_null();
                    continue;
                }
                let text = std::str::from_utf8(views.bytes(row))
                    .map_err(|_| vortex_err!("the text is not UTF-8"))?;
                builder.append_value(text.trim());
            }
        }
        Function::Upper => {
            let mut ascii_buf = Vec::new();
            let mut scratch = String::new();
            for row in 0..rows {
                if !all && !valid.value(row) {
                    builder.append_null();
                    continue;
                }
                let bytes = views.bytes(row);
                if bytes.is_ascii() {
                    ascii_buf.clear();
                    ascii_buf.extend(bytes.iter().map(u8::to_ascii_uppercase));
                    builder.append_value(&ascii_buf);
                } else {
                    let text = std::str::from_utf8(bytes)
                        .map_err(|_| vortex_err!("the text is not UTF-8"))?;
                    scratch.clear();
                    for ch in text.chars() {
                        for upper in ch.to_uppercase() {
                            scratch.push(upper);
                        }
                    }
                    builder.append_value(&scratch);
                }
            }
        }
        _ => vortex_bail!("expected single-input text function"),
    }
    Ok(builder.finish())
}

enum ConcatInput {
    Const(ByteBuffer),
    Array(VarBinViewArray),
}

fn concat_text(
    inputs: Vec<ArrayRef>,
    dtype: DType,
    valid: &Mask,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let rows = valid.len();
    if valid.all_false() {
        return Ok(ConstantArray::new(Scalar::null(dtype), rows).into_array());
    }
    let mut all_const = true;
    let mut resolved = Vec::with_capacity(inputs.len());
    for input in inputs {
        if let Some(scalar) = input.as_constant() {
            match scalar.as_utf8().value() {
                None => {
                    return Ok(ConstantArray::new(Scalar::null(dtype), rows).into_array());
                }
                Some(text) => {
                    resolved.push(ConcatInput::Const(text.inner().clone()));
                }
            }
        } else {
            all_const = false;
            resolved.push(ConcatInput::Array(input.execute::<VarBinViewArray>(ctx)?));
        }
    }
    if all_const {
        let mut joined = String::new();
        for part in &resolved {
            if let ConcatInput::Const(bytes) = part {
                let s = std::str::from_utf8(bytes.as_slice())
                    .map_err(|_| vortex_err!("the text is not UTF-8"))?;
                joined.push_str(s);
            }
        }
        return Ok(
            ConstantArray::new(Scalar::utf8(joined, dtype.nullability()), rows).into_array(),
        );
    }
    enum PartView<'a> {
        Const(&'a [u8]),
        Views(vortex::array::arrays::varbinview::ResolvedViews<'a>),
    }
    let parts: Vec<PartView<'_>> = resolved
        .iter()
        .map(|item| match item {
            ConcatInput::Const(bytes) => PartView::Const(bytes.as_slice()),
            ConcatInput::Array(array) => PartView::Views(array.resolved_views()),
        })
        .collect();
    let mut builder = VarBinViewBuilder::with_capacity_in(dtype, rows, ctx.allocator().clone());
    let mut joined = Vec::new();
    let all = valid.all_true();
    for row in 0..rows {
        if !all && !valid.value(row) {
            builder.append_null();
            continue;
        }
        joined.clear();
        for part in &parts {
            match part {
                PartView::Const(bytes) => joined.extend_from_slice(bytes),
                PartView::Views(views) => joined.extend_from_slice(views.bytes(row)),
            }
        }
        builder.append_value(&joined);
    }
    Ok(builder.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_split_and_start() {
        // 400 years are a whole cycle; start before the epoch to cover negative counts.
        let mut expected = (1799, 12, 31);
        let months = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        for days in -62_091..90_000 {
            let (mut year, mut month, mut day) = expected;
            let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
            let length = months[month as usize - 1] + i64::from(leap && month == 2);
            day += 1;
            if day > length {
                (month, day) = (month + 1, 1);
            }
            if month > 12 {
                (year, month) = (year + 1, 1);
            }
            expected = (year, month, day);
            assert_eq!(civil(days), expected, "{days}");
            let quarter = (month - 1) / 3 * 3 + 1;
            assert_eq!(civil(Period::Month.start(days)), (year, month, 1));
            assert_eq!(civil(Period::Quarter.start(days)), (year, quarter, 1));
            assert_eq!(civil(Period::Year.start(days)), (year, 1, 1));
            assert_eq!(weekday(Period::Week.start(days)), 0);
        }
        assert_eq!(weekday(0), 3);
    }

    #[test]
    fn rounding_uses_the_exact_value() {
        for (value, digits, expected) in [
            (2.675, 2, 2.67),
            (1.115, 2, 1.11),
            (0.125, 2, 0.13),
            (-0.125, 2, -0.13),
            (2.5, 0, 3.0),
            (1e300, 3, 1e300),
        ] {
            assert_eq!(round_exact(value, digits), expected, "{value}");
        }
        assert!(round_exact(f64::NAN, 2).is_nan());
    }

    #[test]
    fn division_by_a_constant_is_exact() {
        let mut divisors = vec![2, 3, 5, 7, 10, 641, 3_600_000_000, i64::MAX - 1, i64::MAX];
        for shift in 1..63 {
            let power = 1i64 << shift;
            divisors.extend(
                [power - 1, power, power + 1]
                    .into_iter()
                    .filter(|&d| d >= 2),
            );
        }
        let mut random = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..500 {
            random = random.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            divisors.push(((random >> (1 + random % 60)) as i64).max(2));
        }
        for divisor in divisors {
            let divide = Divide::by(divisor);
            let mut values = vec![0, 1, -1, i64::MIN, i64::MIN + 1, i64::MAX, i64::MAX - 1];
            for _ in 0..200 {
                random = random.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
                let value = (random as i64) >> (random % 61);
                // Quotients change next to multiples of the divisor.
                let multiple = value / divisor * divisor;
                values.extend([
                    value,
                    multiple,
                    multiple.saturating_sub(1),
                    multiple.saturating_add(1),
                ]);
            }
            for value in values {
                assert_eq!(divide.of(value), value / divisor, "{value} / {divisor}");
            }
        }
    }
}
