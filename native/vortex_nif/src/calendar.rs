//! Exact conversion of Elixir calendar and `Decimal` structs to their stored integers.

use arrow_buffer::i256;
use rustler::{Atom, Term};
use vortex::temporal::datetime::{TemporalMetadata, TimeUnit};

use crate::{atoms, convert};

const DAY_US: i128 = 86_400_000_000;

fn field<'a>(term: Term<'a>, name: Atom) -> Result<Term<'a>, Atom> {
    term.map_get(name).map_err(|_| atoms::schema_mismatch())
}

fn integer(term: Term, name: Atom) -> Result<i64, Atom> {
    field(term, name)?
        .decode()
        .map_err(|_| atoms::schema_mismatch())
}

fn atom(term: Term, name: Atom) -> Result<Atom, Atom> {
    field(term, name)?
        .decode()
        .map_err(|_| atoms::schema_mismatch())
}

/// Days from 1970-01-01 in the proleptic Gregorian calendar.
fn epoch_days(term: Term) -> Result<i128, Atom> {
    let (year, month, day) = (
        i128::from(integer(term, atoms::year())?),
        i128::from(integer(term, atoms::month())?),
        i128::from(integer(term, atoms::day())?),
    );
    // Years start in March, so that the leap day is the last day of a year.
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Ok(era * 146_097 + day_of_era - 719_468)
}

fn day_microseconds(term: Term) -> Result<i128, Atom> {
    let seconds = integer(term, atoms::hour())? * 3600
        + integer(term, atoms::minute())? * 60
        + integer(term, atoms::second())?;
    let (micros, _precision): (i64, i64) = field(term, atoms::microsecond())?
        .decode()
        .map_err(|_| atoms::schema_mismatch())?;
    Ok(i128::from(seconds) * 1_000_000 + i128::from(micros))
}

fn stored(micros: i128, unit: TimeUnit) -> Result<i64, Atom> {
    let divisor = match unit {
        TimeUnit::Nanoseconds => {
            return i64::try_from(micros * 1000).map_err(|_| atoms::overflow());
        }
        TimeUnit::Microseconds => 1,
        TimeUnit::Milliseconds => 1000,
        TimeUnit::Seconds => 1_000_000,
        TimeUnit::Days => DAY_US,
    };
    if micros % divisor != 0 {
        return Err(atoms::invalid_cast());
    }
    i64::try_from(micros / divisor).map_err(|_| atoms::overflow())
}

/// Converts a `Date`, `Time`, `NaiveDateTime` or `DateTime` to the integer that the dtype
/// stores, or fails when the unit cannot hold it exactly.
pub fn temporal_input(term: Term, metadata: &TemporalMetadata) -> Result<i64, Atom> {
    let module = atom(term, atoms::__struct__())?;
    if atom(term, atoms::calendar())? != atoms::iso() {
        return Err(atoms::schema_mismatch());
    }
    match metadata {
        TemporalMetadata::Date(unit) if module == atoms::date_module() => {
            stored(epoch_days(term)? * DAY_US, **unit)
        }
        TemporalMetadata::Time(unit) if module == atoms::time_module() => {
            stored(day_microseconds(term)?, **unit)
        }
        TemporalMetadata::Timestamp(unit, None) if module == atoms::naive_module() => {
            stored(epoch_days(term)? * DAY_US + day_microseconds(term)?, **unit)
        }
        TemporalMetadata::Timestamp(unit, Some(_)) if module == atoms::datetime_module() => {
            let offset = integer(term, atoms::utc_offset())? + integer(term, atoms::std_offset())?;
            let local = epoch_days(term)? * DAY_US + day_microseconds(term)?;
            stored(local - i128::from(offset) * 1_000_000, **unit)
        }
        _ => Err(atoms::schema_mismatch()),
    }
}

/// Converts a finite `Decimal` to its unscaled value, or fails when it needs more digits than
/// the scale keeps.
pub fn decimal_input(term: Term, scale: i8) -> Result<i256, Atom> {
    if atom(term, atoms::__struct__())? != atoms::decimal_module() {
        return Err(atoms::schema_mismatch());
    }
    let coefficient = convert::unscaled_input(field(term, atoms::coef())?)?;
    if coefficient == i256::ZERO {
        return Ok(coefficient);
    }
    let shift = integer(term, atoms::exp())?
        .checked_add(i64::from(scale))
        .ok_or_else(atoms::overflow)?;
    // No 256-bit integer has more than 77 digits.
    let too_far = if shift < 0 {
        atoms::invalid_cast()
    } else {
        atoms::overflow()
    };
    let digits = u32::try_from(shift.unsigned_abs())
        .ok()
        .filter(|digits| *digits <= 76)
        .ok_or(too_far)?;
    let power = i256::from_i128(10).wrapping_pow(digits);
    let value = if shift >= 0 {
        coefficient.checked_mul(power).ok_or_else(atoms::overflow)?
    } else if coefficient.wrapping_rem(power) == i256::ZERO {
        coefficient.wrapping_div(power)
    } else {
        return Err(atoms::invalid_cast());
    };
    Ok(if integer(term, atoms::sign())? < 0 {
        value.wrapping_neg()
    } else {
        value
    })
}
