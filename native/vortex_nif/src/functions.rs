//! Scalar functions that the pinned upstream lacks: parts and buckets of dates and times,
//! rounding, remainders and a few text functions.
//!
//! Like the divisor guard, they exist in this library's sessions only and are never persisted.

use std::fmt;
use std::hash::{Hash, Hasher};

use regex::bytes::{Regex, RegexBuilder};
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::{BoolArray, ExtensionArray, PrimitiveArray, VarBinViewArray};
use vortex::array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex::array::kernel::SupportsFn;
use vortex::array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex::array::validity::Validity;
use vortex::array::{
    ArrayRef, ExecutionCtx, IntoArray, match_each_float_ptype, match_each_integer_ptype,
};
use vortex::buffer::{BitBuffer, Buffer};
use vortex::dtype::{DType, NativePType, Nullability, PType};
use vortex::error::{VortexResult, vortex_bail, vortex_err};
use vortex::expr::{Expression, ScalarFnExprExt};
use vortex::mask::Mask;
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
        let mut valid = Mask::new_true(rows);
        for input in &inputs {
            if input.dtype().is_nullable() {
                valid = &valid & &input.validity()?.execute_mask(rows, ctx)?;
            }
        }
        match function {
            Function::Upper | Function::Trim | Function::Concat => {
                text(function, inputs, dtype, &valid, ctx)
            }
            Function::Matches(pattern) => {
                let input = inputs[0].clone().execute::<VarBinViewArray>(ctx)?;
                let views = input.resolved_views();
                let bits = BitBuffer::collect_bool(rows, |row| {
                    valid.value(row) && pattern.0.is_match(views.bytes(row))
                });
                BoolArray::try_new(bits, Validity::from_mask(valid, dtype.nullability()))
                    .map(IntoArray::into_array)
            }
            Function::Bucket(seconds) => bucket(*seconds, inputs, &dtype, valid, ctx),
            Function::Part(part) => {
                let days_or_units = match temporal(&dtypes[0]) {
                    Some(TemporalMetadata::Time(unit)) => units_per_second(*unit),
                    _ => 1,
                };
                let input = storage(inputs[0].clone(), ctx)?;
                let part = *part;
                let values = integers(&input, &valid, |value| part.of(value, days_or_units));
                Ok(primitive(values, valid, &dtype))
            }
            Function::StartOf(period) => {
                let input = storage(inputs[0].clone(), ctx)?;
                let period = *period;
                let values = integers(&input, &valid, |days| period.start(days) as i32);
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
                match_each_float_ptype!(input.ptype(), |T| {
                    let values: Buffer<T> = input
                        .as_slice::<T>()
                        .iter()
                        .map(|value| {
                            let value = <T as FromFloat>::widen(*value);
                            <T as FromFloat>::from_float(match function {
                                Function::Floor => value.floor(),
                                Function::Ceil => value.ceil(),
                                Function::Abs => value.abs(),
                                Function::Round(digits) => <T as FromFloat>::round(value, *digits),
                                _ => value,
                            })
                        })
                        .collect();
                    Ok(primitive(values, valid, &dtype))
                })
            }
            Function::Abs => {
                let input = inputs[0].clone().execute::<PrimitiveArray>(ctx)?;
                match_each_integer_ptype!(input.ptype(), |T| {
                    let mut overflow = false;
                    let values: Buffer<T> = input
                        .as_slice::<T>()
                        .iter()
                        .enumerate()
                        .map(|(row, value)| {
                            if *value > 0 {
                                return *value;
                            }
                            (0 as T).checked_sub(*value).unwrap_or_else(|| {
                                overflow |= valid.value(row);
                                0
                            })
                        })
                        .collect();
                    if overflow {
                        vortex_bail!("{OVERFLOW}");
                    }
                    Ok(primitive(values, valid, &dtype))
                })
            }
            Function::Remainder => {
                let left = inputs[0].clone().execute::<PrimitiveArray>(ctx)?;
                let right = inputs[1].clone().execute::<PrimitiveArray>(ctx)?;
                match_each_integer_ptype!(left.ptype(), |T| {
                    let mut zero = false;
                    let values: Buffer<T> = left
                        .as_slice::<T>()
                        .iter()
                        .zip(right.as_slice::<T>())
                        .enumerate()
                        .map(|(row, (left, right))| {
                            if *right == 0 {
                                zero |= valid.value(row);
                                return 0;
                            }
                            // MIN rem -1 is zero.
                            left.wrapping_rem(*right)
                        })
                        .collect();
                    if zero {
                        vortex_bail!("{}", crate::guard::MESSAGE);
                    }
                    Ok(primitive(values, valid, &dtype))
                })
            }
            _ => vortex_bail!("unsupported input"),
        }
    }

    fn is_strict(&self, _function: &Self::Options) -> bool {
        true
    }
}

trait FromFloat {
    fn widen(self) -> f64;
    fn from_float(value: f64) -> Self;
    /// Rounds a value of this type, widened to `f64`, to some decimal digits.
    fn round(value: f64, digits: u8) -> f64;
}

impl FromFloat for f64 {
    fn widen(self) -> f64 {
        self
    }

    fn from_float(value: f64) -> Self {
        value
    }

    /// Rounds the exact value of a float half away from zero, as `Float.round/2` does.
    fn round(value: f64, digits: u8) -> f64 {
        if digits == 0 {
            return value.round();
        }
        let power = 10f64.powi(i32::from(digits));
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
}

impl FromFloat for f32 {
    fn widen(self) -> f64 {
        f64::from(self)
    }

    fn from_float(value: f64) -> Self {
        value as f32
    }

    fn round(value: f64, digits: u8) -> f64 {
        <f64 as FromFloat>::round(value, digits)
    }
}

impl FromFloat for vortex::dtype::half::f16 {
    fn widen(self) -> f64 {
        self.to_f64()
    }

    fn from_float(value: f64) -> Self {
        Self::from_f64(value)
    }

    fn round(value: f64, digits: u8) -> f64 {
        <f64 as FromFloat>::round(value, digits)
    }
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
    let all = valid.all_true();
    match_each_integer_ptype!(array.ptype(), |S| {
        array
            .as_slice::<S>()
            .iter()
            .enumerate()
            .map(|(row, value)| {
                if all || valid.value(row) {
                    map(*value as i64)
                } else {
                    T::default()
                }
            })
            .collect()
    })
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
fn days_before(year: i64, month: i64) -> i64 {
    const DAYS: [i64; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let leap = year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0);
    DAYS[(month - 1) as usize] + i64::from(leap && month > 2)
}

/// Days since the last Monday; 1970-01-01 was a Thursday.
fn weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7)
}

impl Part {
    /// `value` is a day count, or a time of day in units of which a second has `per_second`.
    fn of(self, value: i64, per_second: i64) -> i64 {
        match self {
            Self::Year => civil(value).0,
            Self::Quarter => (civil(value).1 + 2) / 3,
            Self::Month => civil(value).1,
            Self::Day => civil(value).2,
            Self::Weekday => weekday(value) + 1,
            Self::Hour => value / per_second / 3600,
            Self::Minute => value / per_second / 60 % 60,
            Self::Second => value / per_second % 60,
        }
    }
}

impl Period {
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

fn text(
    function: &Function,
    inputs: Vec<ArrayRef>,
    dtype: DType,
    valid: &Mask,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let rows = valid.len();
    let inputs = inputs
        .into_iter()
        .map(|input| input.execute::<VarBinViewArray>(ctx))
        .collect::<VortexResult<Vec<_>>>()?;
    let views: Vec<_> = inputs.iter().map(|input| input.resolved_views()).collect();
    let mut builder = VarBinViewBuilder::with_capacity_in(dtype, rows, ctx.allocator().clone());
    let mut joined = Vec::new();
    for row in 0..rows {
        if !valid.value(row) {
            builder.append_null();
            continue;
        }
        let bytes = views[0].bytes(row);
        match function {
            Function::Concat => {
                joined.clear();
                for view in &views {
                    joined.extend_from_slice(view.bytes(row));
                }
                builder.append_value(&joined);
            }
            Function::Upper if bytes.is_ascii() => {
                joined.clear();
                joined.extend(bytes.iter().map(u8::to_ascii_uppercase));
                builder.append_value(&joined);
            }
            _ => {
                let text =
                    std::str::from_utf8(bytes).map_err(|_| vortex_err!("the text is not UTF-8"))?;
                if *function == Function::Trim {
                    builder.append_value(text.trim());
                } else {
                    builder.append_value(text.to_uppercase());
                }
            }
        }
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
        let round = <f64 as FromFloat>::round;
        for (value, digits, expected) in [
            (2.675, 2, 2.67),
            (1.115, 2, 1.11),
            (0.125, 2, 0.13),
            (-0.125, 2, -0.13),
            (2.5, 0, 3.0),
            (1e300, 3, 1e300),
        ] {
            assert_eq!(round(value, digits), expected, "{value}");
        }
        assert!(round(f64::NAN, 2).is_nan());
    }
}
