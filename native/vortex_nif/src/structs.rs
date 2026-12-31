//! Elixir's calendar structs and Decimals for stored integers.
//!
//! Every struct is made from one that Elixir passed in, so it has exactly the fields of the
//! running versions. Replacing a field copies a struct, and the copies share the memory of the
//! field names, as structs made in Elixir do. Each copy costs time, however, so a struct starts
//! from one with nearly the same fields, and all fields are set at once if there is none.

use rustler::sys::{
    ERL_NIF_TERM, enif_make_int64, enif_make_map_from_arrays, enif_make_map_update,
    enif_make_tuple_from_array,
};
use rustler::types::map::MapIterator;
use rustler::{Atom, Decoder, Env, NifResult, Term};
use vortex::dtype::extension::ExtDTypeRef;
use vortex::temporal::datetime::{AnyTemporal, TemporalMetadata, TimeUnit};

use crate::atoms;
use crate::functions::civil;

/// The dates or minutes of one column that are kept, about 11 years or 3 days of them.
const KEPT: usize = 4096;

/// How many more minutes of a column may be new than known before they are no longer kept.
const CREDIT: usize = 1024;

/// The most fields to replace one by one.
const FEW: usize = 2;

const DAY_SECONDS: i64 = 86_400;

/// Structs to copy: the first moments of 1970, and a Decimal of zero. The terms belong to the
/// call that they were passed to.
#[derive(Clone, Copy)]
pub struct Templates {
    date: ERL_NIF_TERM,
    time: ERL_NIF_TERM,
    naive: ERL_NIF_TERM,
    datetime: ERL_NIF_TERM,
    decimal: ERL_NIF_TERM,
}

impl<'a> Decoder<'a> for Templates {
    fn decode(term: Term<'a>) -> NifResult<Self> {
        let (date, time, naive, datetime, decimal): (Term, Term, Term, Term, Term) =
            term.decode()?;
        Ok(Self {
            date: date.as_c_arg(),
            time: time.as_c_arg(),
            naive: naive.as_c_arg(),
            datetime: datetime.as_c_arg(),
            decimal: decimal.as_c_arg(),
        })
    }
}

/// A copy of a struct with another value of one field.
#[inline]
fn with(
    env: Env<'_>,
    map: ERL_NIF_TERM,
    field: Atom,
    value: ERL_NIF_TERM,
) -> Result<ERL_NIF_TERM, Atom> {
    let mut copy: ERL_NIF_TERM = 0;
    // SAFETY: All terms belong to `env` or are atoms.
    let done =
        unsafe { enif_make_map_update(env.as_c_arg(), map, field.as_c_arg(), value, &mut copy) };
    if done == 0 {
        return Err(atoms::internal());
    }
    Ok(copy)
}

#[inline]
fn integer(env: Env<'_>, value: i64) -> ERL_NIF_TERM {
    unsafe { enif_make_int64(env.as_c_arg(), value) }
}

fn microsecond(env: Env<'_>, value: i64, precision: i64) -> ERL_NIF_TERM {
    let pair = [integer(env, value), integer(env, precision)];
    unsafe { enif_make_tuple_from_array(env.as_c_arg(), pair.as_ptr(), 2) }
}

/// A field with a number.
struct Part {
    name: Atom,
    /// Where it is among all fields.
    place: usize,
    number: i64,
}

/// Makes structs that differ in the numbers of some fields.
struct Shape<'a> {
    env: Env<'a>,
    names: Vec<ERL_NIF_TERM>,
    /// The fields of `last`.
    values: Vec<ERL_NIF_TERM>,
    parts: Vec<Part>,
    last: ERL_NIF_TERM,
}

impl<'a> Shape<'a> {
    fn new(env: Env<'a>, template: ERL_NIF_TERM, parts: &[Atom]) -> Result<Self, Atom> {
        // SAFETY: The template belongs to `env`.
        let fields = MapIterator::new(unsafe { Term::new(env, template) });
        let fields: Vec<(Term, Term)> = fields.ok_or_else(atoms::internal)?.collect();
        let parts = parts.iter().map(|&name| {
            let place = fields.iter().position(|(field, _)| name == *field);
            let place = place.ok_or_else(atoms::internal)?;
            let number = fields[place].1.decode().map_err(|_| atoms::internal())?;
            Ok(Part {
                name,
                place,
                number,
            })
        });
        Ok(Self {
            env,
            parts: parts.collect::<Result<_, Atom>>()?,
            names: fields.iter().map(|(name, _)| name.as_c_arg()).collect(),
            values: fields.iter().map(|(_, value)| value.as_c_arg()).collect(),
            last: template,
        })
    }

    /// The struct with these numbers, in the order of the parts.
    fn with(&mut self, numbers: &[i64]) -> Result<ERL_NIF_TERM, Atom> {
        let changed = self.parts.iter().zip(numbers);
        let few = changed
            .filter(|(part, number)| part.number != **number)
            .count()
            <= FEW;
        for (part, &number) in self.parts.iter_mut().zip(numbers) {
            if part.number != number {
                part.number = number;
                let value = integer(self.env, number);
                self.values[part.place] = value;
                if few {
                    self.last = with(self.env, self.last, part.name, value)?;
                }
            }
        }
        if !few {
            self.last = self.whole(&self.values)?;
        }
        Ok(self.last)
    }

    /// Sets all fields at once.
    fn whole(&self, values: &[ERL_NIF_TERM]) -> Result<ERL_NIF_TERM, Atom> {
        let mut term: ERL_NIF_TERM = 0;
        // SAFETY: There are as many names as values, and all belong to `env`.
        let made = unsafe {
            enif_make_map_from_arrays(
                self.env.as_c_arg(),
                self.names.as_ptr(),
                values.as_ptr(),
                self.names.len(),
                &mut term,
            )
        };
        if made == 0 {
            return Err(atoms::internal());
        }
        Ok(term)
    }
}

/// Makes the structs of a column of dates, times or timestamps.
pub struct Temporal<'a> {
    shape: Shape<'a>,
    /// Structs by their day, or by their second in the place of its minute. No term is 0.
    kept: Vec<(i64, ERL_NIF_TERM)>,
    kind: Kind,
}

enum Kind {
    Date { per_day: i64 },
    Clock(Clock),
}

struct Clock {
    dated: bool,
    per_second: i64,
    precision: i64,
    /// Where the microsecond is among all fields.
    fraction: usize,
    credit: usize,
    /// The fields of a struct of which no other is made.
    values: Vec<ERL_NIF_TERM>,
}

impl<'a> Temporal<'a> {
    /// Returns `None` for types without an exact struct, whose integers are the values.
    pub fn new(
        env: Env<'a>,
        templates: &Templates,
        dtype: &ExtDTypeRef,
        rows: usize,
    ) -> Result<Option<Self>, Atom> {
        let Some(metadata) = dtype.metadata_opt::<AnyTemporal>() else {
            return Ok(None);
        };
        let kept = vec![(0, 0); rows.clamp(1, KEPT).next_power_of_two()];
        let parts = [
            atoms::hour(),
            atoms::minute(),
            atoms::second(),
            atoms::year(),
            atoms::month(),
            atoms::day(),
        ];
        let (template, dated, unit) = match metadata {
            TemporalMetadata::Date(unit) => {
                let per_day = match *unit {
                    TimeUnit::Days => 1,
                    TimeUnit::Milliseconds => 1_000 * DAY_SECONDS,
                    _ => return Ok(None),
                };
                return Ok(Some(Self {
                    shape: Shape::new(env, templates.date, &parts[3..])?,
                    kept,
                    kind: Kind::Date { per_day },
                }));
            }
            TemporalMetadata::Time(unit) => (templates.time, false, *unit),
            TemporalMetadata::Timestamp(unit, None) => (templates.naive, true, *unit),
            TemporalMetadata::Timestamp(unit, Some(_)) => (templates.datetime, true, *unit),
            TemporalMetadata::Duration(_) => return Ok(None),
        };
        let (per_second, precision) = match unit {
            TimeUnit::Microseconds => (1_000_000, 6),
            TimeUnit::Milliseconds => (1_000, 3),
            TimeUnit::Seconds => (1, 0),
            TimeUnit::Nanoseconds | TimeUnit::Days => return Ok(None),
        };
        let name = atoms::microsecond();
        let template = with(env, template, name, microsecond(env, 0, precision))?;
        let shape = Shape::new(env, template, &parts[..if dated { 6 } else { 3 }])?;
        let fraction = shape
            .names
            .iter()
            .position(|&other| other == name.as_c_arg());
        Ok(Some(Self {
            shape,
            kept,
            kind: Kind::Clock(Clock {
                dated,
                per_second,
                precision,
                fraction: fraction.ok_or_else(atoms::internal)?,
                credit: CREDIT,
                values: Vec::new(),
            }),
        }))
    }

    /// The struct of a stored value. Fails with `inexact` if there is none.
    #[inline]
    pub fn term(&mut self, count: i64) -> Result<ERL_NIF_TERM, Atom> {
        let per_day = match &mut self.kind {
            Kind::Clock(clock) => return clock.term(&mut self.shape, &mut self.kept, count),
            Kind::Date { per_day } => *per_day,
        };
        let days = count.div_euclid(per_day);
        // As many days as `Date.add/2` allows.
        if count.rem_euclid(per_day) != 0 || !(-3_652_059..=2_932_896).contains(&days) {
            return Err(atoms::inexact());
        }
        // Neighbors, which often occur together, get places of their own.
        let place = days as usize & (self.kept.len() - 1);
        let (day, term) = self.kept[place];
        if term != 0 && day == days {
            return Ok(term);
        }
        let (year, month, day) = civil(days);
        let term = self.shape.with(&[year, month, day])?;
        self.kept[place] = (days, term);
        Ok(term)
    }
}

impl Clock {
    #[inline]
    fn term(
        &mut self,
        shape: &mut Shape,
        kept: &mut [(i64, ERL_NIF_TERM)],
        count: i64,
    ) -> Result<ERL_NIF_TERM, Atom> {
        let env = shape.env;
        let seconds = count.div_euclid(self.per_second);
        let part = count.rem_euclid(self.per_second) * (1_000_000 / self.per_second);
        let minute = seconds.div_euclid(60);
        let place = minute as usize & (kept.len() - 1);
        let (second, mut term) = kept[place];
        if term == 0 || second != seconds {
            if term != 0 && second.div_euclid(60) == minute {
                self.credit += 1;
                let second = integer(env, seconds.rem_euclid(60));
                term = with(env, term, atoms::second(), second)?;
            } else {
                let numbers = self.numbers(seconds)?;
                let numbers = &numbers[..shape.parts.len()];
                if part != 0 && self.credit == 0 {
                    let values = &mut self.values;
                    values.clone_from(&shape.values);
                    for (part, &number) in shape.parts.iter().zip(numbers) {
                        values[part.place] = integer(env, number);
                    }
                    values[self.fraction] = microsecond(env, part, self.precision);
                    return shape.whole(values);
                }
                self.credit = self.credit.saturating_sub(1);
                term = shape.with(numbers)?;
            }
            kept[place] = (seconds, term);
        }
        if part == 0 {
            return Ok(term);
        }
        let part = microsecond(env, part, self.precision);
        with(env, term, atoms::microsecond(), part)
    }

    /// The numbers of the parts, those of a date last.
    fn numbers(&self, seconds: i64) -> Result<[i64; 6], Atom> {
        // The years -9999 to 9999.
        let range = if self.dated {
            -377_705_116_800..253_402_300_800
        } else {
            0..DAY_SECONDS
        };
        if !range.contains(&seconds) {
            return Err(atoms::inexact());
        }
        let (year, month, day) = civil(seconds.div_euclid(DAY_SECONDS));
        let second = seconds.rem_euclid(DAY_SECONDS);
        let (hour, minute) = (second / 3600, second % 3600 / 60);
        Ok([hour, minute, second % 60, year, month, day])
    }
}

/// Makes the Decimals of a column.
pub struct Decimals<'a> {
    env: Env<'a>,
    /// Zero with the exponent of the column, for each sign.
    positive: ERL_NIF_TERM,
    negative: ERL_NIF_TERM,
}

impl<'a> Decimals<'a> {
    pub fn new(env: Env<'a>, templates: &Templates, scale: i8) -> Result<Self, Atom> {
        let exponent = integer(env, -i64::from(scale));
        let positive = with(env, templates.decimal, atoms::exp(), exponent)?;
        Ok(Self {
            env,
            positive,
            negative: with(env, positive, atoms::sign(), integer(env, -1))?,
        })
    }

    #[inline]
    pub fn term(&self, negative: bool, magnitude: ERL_NIF_TERM) -> Result<ERL_NIF_TERM, Atom> {
        let template = if negative {
            self.negative
        } else {
            self.positive
        };
        with(self.env, template, atoms::coef(), magnitude)
    }
}
