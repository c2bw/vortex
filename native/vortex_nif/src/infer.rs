//! Infers the types of a column of values, or of the columns of rows, in one pass.
//!
//! The rules are those by which `Vortex.DType.infer_problem/2` explains a failure: integers and
//! floats become floats, atoms become text, and lists and maps combine what they hold. The order
//! of the values does not matter, so each is added to the type of those before it.
//!
//! Finding the types of all values takes about as long as building an array of them. So the first
//! values tell the types of plain values, and of lists and maps of them. If they are wrong,
//! building the array fails, and all values are looked at.

use std::collections::HashMap;

use rustler::sys::{ERL_NIF_TERM, enif_get_double, enif_get_int64, enif_get_list_cell};
use rustler::types::map::MapIterator;
use rustler::{Atom, Binary, Encoder, Env, Term, TermType};
use vortex::array::ArrayRef;
use vortex::dtype::DType;

use crate::arrays::InputError;
use crate::request::guarded;
use crate::{atoms, convert};

/// Values below this depth are not looked at. No dtype may be as deep, so building an array of
/// them fails, whatever they are.
const DEPTH: usize = 2 * convert::MAX_DEPTH;

/// The most rows that one call takes.
const MAX_ROWS: usize = 1_000_000;

/// How many values tell the type of the others.
const FIRST: usize = 100;

/// The most digits of a decimal type.
const DIGITS: i64 = 76;

#[derive(Default)]
enum Kind<'a> {
    /// No value but nulls so far.
    #[default]
    Empty,
    Bool,
    Integer,
    Float,
    /// NaN and the infinities, which are atoms.
    Special,
    Text,
    Atom,
    Date,
    Time,
    Naive,
    /// With its time zone.
    DateTime(Term<'a>),
    /// The most digits before and after the point.
    Decimal(i64, i64),
    List(Box<Type<'a>>),
    Map(Box<Fields<'a>>),
}

#[derive(Default)]
struct Type<'a> {
    nullable: bool,
    kind: Kind<'a>,
}

/// The fields of maps, which all have the same names, as atoms or as text.
#[derive(Default)]
struct Fields<'a> {
    fields: Vec<Field<'a>>,
    places: HashMap<Vec<u8>, usize>,
    maps: usize,
}

struct Field<'a> {
    /// As in the first map.
    key: Term<'a>,
    name: Vec<u8>,
    /// The number of the last map with it.
    seen: usize,
    values: Type<'a>,
}

fn is_float(env: Env<'_>, term: ERL_NIF_TERM) -> bool {
    let mut value = 0.0;
    unsafe { enif_get_double(env.as_c_arg(), term, &mut value) != 0 }
}

/// Whether a term is an integer of 64 bits.
fn is_integer(env: Env<'_>, term: ERL_NIF_TERM) -> bool {
    let mut value = 0;
    unsafe { enif_get_int64(env.as_c_arg(), term, &mut value) != 0 }
}

/// The bytes of a binary, or nothing for other terms, such as bitstrings with a part of a byte.
fn bytes<'a>(term: Term<'a>) -> Option<&'a [u8]> {
    Binary::from_term(term).ok().map(|binary| binary.as_slice())
}

/// The text of an atom, also one with characters that Latin-1 does not have.
fn atom_text(atom: Term<'_>) -> Option<Vec<u8>> {
    if let Ok(name) = atom.atom_to_string() {
        return Some(name.into_bytes());
    }
    const VERSION: u8 = 131;
    const ATOM_UTF8_EXT: u8 = 118;
    const SMALL_ATOM_UTF8_EXT: u8 = 119;
    match atom.to_binary().as_slice() {
        [VERSION, SMALL_ATOM_UTF8_EXT, _, name @ ..]
        | [VERSION, ATOM_UTF8_EXT, _, _, name @ ..] => Some(name.to_vec()),
        _ => None,
    }
}

/// The name of a field. Elixir refuses `nil`, `true` and `false`, with a message.
fn name(key: Term<'_>) -> Option<Vec<u8>> {
    if !key.is_atom() {
        return bytes(key).map(<[u8]>::to_vec);
    }
    let reserved = atoms::nil() == key || atoms::true_() == key || atoms::false_() == key;
    if reserved { None } else { atom_text(key) }
}

/// The kind of a struct, if its values have a type.
fn of_struct<'a>(value: Term<'a>, module: Term<'a>) -> Option<Kind<'a>> {
    let env = value.get_env();
    if atoms::date_module() == module {
        Some(Kind::Date)
    } else if atoms::time_module() == module {
        Some(Kind::Time)
    } else if atoms::naive_module() == module {
        Some(Kind::Naive)
    } else if atoms::datetime_module() == module {
        let zone = value.map_get(atoms::time_zone().to_term(env)).ok()?;
        Some(Kind::DateTime(zone))
    } else if atoms::decimal_module() == module {
        let coefficient = value.map_get(atoms::coef().to_term(env)).ok()?;
        let exponent: i64 = value
            .map_get(atoms::exp().to_term(env))
            .ok()?
            .decode()
            .ok()?;
        let digits = digits(coefficient)?;
        // The types of longer ones do not exist, and this keeps sums in range.
        if !(-DIGITS..=DIGITS).contains(&exponent) {
            return None;
        }
        Some(Kind::Decimal(
            (digits + exponent).max(0),
            (-exponent).max(0),
        ))
    } else {
        None
    }
}

/// Whether a time zone is UTC, which has two names.
fn utc(zone: Term<'_>) -> bool {
    bytes(zone).is_some_and(|zone| zone == b"Etc/UTC" || zone == b"UTC")
}

/// How many digits an integer has, or nothing if they are too many for a decimal.
fn digits(coefficient: Term<'_>) -> Option<i64> {
    if let Ok(value) = coefficient.decode::<i64>() {
        return Some(
            value
                .unsigned_abs()
                .checked_ilog10()
                .map_or(1, |power| i64::from(power) + 1),
        );
    }
    let mut rest = convert::unscaled_input(coefficient).ok()?;
    let ten = arrow_buffer::i256::from_i128(10);
    let mut digits = 0;
    while rest != arrow_buffer::i256::ZERO {
        rest = rest.wrapping_div(ten);
        digits += 1;
    }
    Some(digits)
}

impl<'a> Type<'a> {
    /// Extends the type by a value. Returns whether there is one for all of them.
    fn add(&mut self, value: Term<'a>, depth: usize) -> bool {
        let kind = match value.get_type() {
            TermType::Integer => Kind::Integer,
            TermType::Float => Kind::Float,
            TermType::Binary if value.is_binary() => Kind::Text,
            TermType::Atom => {
                if atoms::nil() == value {
                    self.nullable = true;
                    return true;
                }
                if atoms::true_() == value || atoms::false_() == value {
                    Kind::Bool
                } else if atoms::nan() == value
                    || atoms::infinity() == value
                    || atoms::neg_infinity() == value
                {
                    Kind::Special
                } else {
                    Kind::Atom
                }
            }
            TermType::List | TermType::Map if depth == DEPTH => Kind::Bool,
            TermType::List => return self.add_list(value, depth),
            TermType::Map => {
                let module = value.map_get(atoms::__struct__().to_term(value.get_env()));
                match module {
                    Ok(module) if module.is_atom() => match of_struct(value, module) {
                        Some(kind) => kind,
                        None => return false,
                    },
                    _ => return self.add_map(value, depth),
                }
            }
            _ => return false,
        };
        self.join(kind)
    }

    /// Extends the type by one without lists or maps.
    #[inline]
    fn join(&mut self, kind: Kind<'a>) -> bool {
        use Kind::*;
        let joined = match (&self.kind, &kind) {
            (Empty, _) => kind,
            (Bool, Bool)
            | (Integer, Integer)
            | (Float, Float)
            | (Special, Special)
            | (Text, Text)
            | (Atom, Atom)
            | (Date, Date)
            | (Time, Time)
            | (Naive, Naive) => return true,
            (DateTime(zone), DateTime(other)) => {
                return zone == other || (utc(*zone) && utc(*other));
            }
            (Integer | Float | Special, Integer | Float | Special) => Float,
            (Text | Atom | Special, Text | Atom | Special) => Text,
            (Decimal(whole, scale), Decimal(other_whole, other_scale)) => {
                Decimal(*whole.max(other_whole), *scale.max(other_scale))
            }
            _ => return false,
        };
        self.kind = joined;
        true
    }

    fn add_list(&mut self, value: Term<'a>, depth: usize) -> bool {
        if matches!(self.kind, Kind::Empty) {
            self.kind = Kind::List(Box::default());
        }
        let Kind::List(elements) = &mut self.kind else {
            return false;
        };
        elements.add_all(value, depth + 1)
    }

    /// Extends the type by each element of a list.
    fn add_all(&mut self, list: Term<'a>, depth: usize) -> bool {
        self.add_first(list, usize::MAX, depth)
    }

    /// Extends the type by some elements of a list, from the first one on.
    fn add_first(&mut self, list: Term<'a>, mut most: usize, depth: usize) -> bool {
        let env = list.get_env();
        let mut rest = list.as_c_arg();
        let mut head: ERL_NIF_TERM = 0;
        // SAFETY: The elements and the rest of a list belong to the same environment.
        while most > 0
            && unsafe { enif_get_list_cell(env.as_c_arg(), rest, &mut head, &mut rest) } != 0
        {
            most -= 1;
            // Long lists of one kind of number are common.
            let same = match self.kind {
                Kind::Float => is_float(env, head),
                Kind::Integer => is_integer(env, head),
                _ => false,
            };
            if !same && !self.add(unsafe { Term::new(env, head) }, depth) {
                return false;
            }
        }
        // An improper list ends in something else.
        most == 0 || unsafe { Term::new(env, rest) }.is_empty_list()
    }

    /// Whether an array of this type only takes values that have this type. Integers also stand
    /// for stored dates and decimals, and all time zones are taken as one.
    fn guessable(&self) -> bool {
        match &self.kind {
            Kind::Bool | Kind::Integer | Kind::Float | Kind::Special | Kind::Text | Kind::Atom => {
                true
            }
            Kind::List(elements) => elements.guessable(),
            Kind::Map(fields) => fields.fields.iter().all(|field| field.values.guessable()),
            _ => false,
        }
    }

    fn native(&self, env: Env<'a>) -> Result<DType, Atom> {
        convert::dtype(self.dtype(env).ok_or_else(atoms::schema_mismatch)?)
    }

    fn add_map(&mut self, value: Term<'a>, depth: usize) -> bool {
        if matches!(self.kind, Kind::Empty) {
            self.kind = Kind::Map(Box::default());
        }
        let Kind::Map(fields) = &mut self.kind else {
            return false;
        };
        fields.add(value, depth + 1).is_some()
    }

    /// The dtype, unless there are no values to tell it.
    fn dtype(&self, env: Env<'a>) -> Option<Term<'a>> {
        let dtype = match &self.kind {
            Kind::Empty => return None,
            Kind::Bool => atoms::bool().encode(env),
            Kind::Integer => atoms::i64().encode(env),
            Kind::Float | Kind::Special => atoms::f64().encode(env),
            Kind::Text | Kind::Atom => atoms::utf8().encode(env),
            Kind::Date => (atoms::date(), atoms::days()).encode(env),
            Kind::Time => (atoms::time(), atoms::us()).encode(env),
            Kind::Naive => (atoms::timestamp(), atoms::us(), atoms::nil()).encode(env),
            Kind::DateTime(zone) => {
                let zone = if utc(*zone) { "UTC".encode(env) } else { *zone };
                (atoms::timestamp(), atoms::us(), zone).encode(env)
            }
            Kind::Decimal(whole, scale) => {
                let digits = whole + scale;
                if digits > DIGITS {
                    return None;
                }
                // 38 digits leave room for larger values in later batches.
                (atoms::decimal(), digits.max(38), *scale).encode(env)
            }
            Kind::List(elements) => (atoms::list(), elements.dtype(env)?).encode(env),
            Kind::Map(fields) => {
                let mut fields: Vec<&Field> = fields.fields.iter().collect();
                fields.sort_unstable_by(|a, b| a.name.cmp(&b.name));
                let fields = fields
                    .into_iter()
                    .map(|field| {
                        Some((convert::binary(env, &field.name), field.values.dtype(env)?))
                    })
                    .collect::<Option<Vec<_>>>()?;
                (atoms::struct_(), fields).encode(env)
            }
        };
        Some(if self.nullable {
            (atoms::nullable(), dtype).encode(env)
        } else {
            dtype
        })
    }
}

impl<'a> Fields<'a> {
    /// Extends the types of the fields by a map, which has to have the same names.
    fn add(&mut self, map: Term<'a>, depth: usize) -> Option<()> {
        let size = map.map_size().ok()?;
        if size == 0 || (self.maps > 0 && size != self.fields.len()) {
            return None;
        }
        self.maps += 1;
        for (index, (key, value)) in MapIterator::new(map)?.enumerate() {
            // Maps with the same keys list them in the same order.
            let place = match self.fields.get(index) {
                Some(field) if field.key == key => index,
                _ => self.place(key)?,
            };
            let field = &mut self.fields[place];
            // An atom and a text may be the same name.
            if field.seen == self.maps {
                return None;
            }
            field.seen = self.maps;
            if !field.values.add(value, depth) {
                return None;
            }
        }
        Some(())
    }

    fn place(&mut self, key: Term<'a>) -> Option<usize> {
        let name = name(key)?;
        if let Some(&place) = self.places.get(&name) {
            return Some(place);
        }
        if self.maps > 1 {
            return None;
        }
        let place = self.fields.len();
        self.places.insert(name.clone(), place);
        self.fields.push(Field {
            key,
            name,
            seen: 0,
            values: Type::default(),
        });
        Some(place)
    }
}

struct Column<'a> {
    key: Term<'a>,
    /// Rows with a value for the key, which may be null.
    seen: usize,
    values: Type<'a>,
}

/// Finds the column of a key.
#[derive(Default)]
struct Keys<'a> {
    atoms: HashMap<ERL_NIF_TERM, usize>,
    texts: HashMap<&'a [u8], usize>,
}

/// The columns in order of first appearance, or an error if a row is not a plain map, a key is
/// neither an atom nor text, or the values of a column have no common type. Without `gaps`, it is
/// also an error if a row lacks a key. Looks at `most` rows.
fn columns(rows: Term<'_>, gaps: bool, most: usize) -> Result<Vec<Column<'_>>, Atom> {
    let mismatch = |_| atoms::schema_mismatch();
    let mut columns: Vec<Column> = Vec::new();
    let mut keys = Keys::default();
    // Also refuses improper lists, on which the iterator below would panic.
    let total = rows.list_length().map_err(mismatch)?.min(most);
    let rows = rows.into_list_iterator().map_err(mismatch)?.take(most);
    for (number, row) in rows.enumerate() {
        // With as many keys as columns, a row that lacks one has another, which is new.
        let known = !gaps && number > 0;
        if known && row.map_size().map_err(mismatch)? != columns.len() {
            return Err(atoms::schema_mismatch());
        }
        // Rows with the same keys list them in the same order, so the next key most often belongs
        // to the next column.
        let mut next = 0;
        for (key, value) in MapIterator::new(row).ok_or_else(atoms::schema_mismatch)? {
            let index = match columns.get(next) {
                Some(column) if column.key == key => next,
                _ => {
                    let new = columns.len();
                    let index = if key.is_atom() {
                        if atoms::__struct__() == key {
                            return Err(atoms::schema_mismatch());
                        }
                        *keys.atoms.entry(key.as_c_arg()).or_insert(new)
                    } else {
                        let text = bytes(key).ok_or_else(atoms::schema_mismatch)?;
                        *keys.texts.entry(text).or_insert(new)
                    };
                    if index == new {
                        if known {
                            return Err(atoms::schema_mismatch());
                        }
                        if new == convert::MAX_FIELDS {
                            return Err(atoms::resource_limit());
                        }
                        columns.push(Column {
                            key,
                            seen: 0,
                            values: Type::default(),
                        });
                    }
                    index
                }
            };
            let column = &mut columns[index];
            column.seen += 1;
            if !column.values.add(value, 1) {
                return Err(atoms::schema_mismatch());
            }
            next = index + 1;
        }
    }
    for column in &mut columns {
        column.values.nullable |= column.seen < total;
    }
    Ok(columns)
}

/// The names of columns, which are put in the order that `Vortex.Array.from_columns/2` gives
/// them: by name, or by key if all rows have the same ones, where atoms come before text.
fn named<'a, 'b>(
    columns: &'b [Column<'a>],
    gaps: bool,
) -> Result<Vec<(String, &'b Column<'a>)>, Atom> {
    let mut named = Vec::with_capacity(columns.len());
    for column in columns.iter() {
        let name = name(column.key).and_then(|name| String::from_utf8(name).ok());
        named.push((name.ok_or_else(atoms::schema_mismatch)?, column));
    }
    named.sort_by(|(a, first), (b, second)| {
        let texts = (!first.key.is_atom()).cmp(&!second.key.is_atom());
        if gaps {
            a.cmp(b)
        } else {
            texts.then_with(|| a.cmp(b))
        }
    });
    Ok(named)
}

/// A table with the types that the first rows have, or nothing if other rows do not fit. Columns
/// of guessed types may have nulls, and are made not nullable if they turn out to have none. The
/// only error is that the rows are too large, which other types would not change.
fn guessed_table<'a>(
    env: Env<'a>,
    rows: Term<'a>,
    total: usize,
    gaps: bool,
) -> Result<Option<ArrayRef>, InputError> {
    let Ok(mut columns) = columns(rows, gaps, FIRST) else {
        return Ok(None);
    };
    // Known before the other rows are looked at. Elixir then takes the rows in parts.
    let cells = total.saturating_mul(columns.len());
    if total > MAX_ROWS || cells.saturating_mul(16) > convert::MAX_INPUT_BYTES {
        return Err((atoms::resource_limit(), None, 0));
    }
    let mut others: Vec<&mut Column> = columns
        .iter_mut()
        .filter(|column| !column.values.guessable())
        .collect();
    // Types that building does not check, or that are not known yet, need all rows.
    if !others.is_empty() {
        for row in rows.into_list_iterator().into_iter().flatten().skip(FIRST) {
            for column in &mut others {
                match row.map_get(column.key) {
                    Ok(value) if !column.values.add(value, 1) => return Ok(None),
                    Ok(_) => {}
                    Err(_) => column.values.nullable = true,
                }
            }
        }
    }
    let Ok(named) = named(&columns, gaps) else {
        return Ok(None);
    };
    let mut fields = Vec::with_capacity(named.len());
    let mut keys = Vec::with_capacity(named.len());
    for (name, column) in named {
        let Ok(dtype) = column.values.native(env) else {
            return Ok(None);
        };
        let dtype = if column.values.guessable() {
            dtype.as_nullable()
        } else {
            dtype
        };
        fields.push((name, dtype));
        keys.push(column.key);
    }
    match build(env, rows, fields, gaps, Some(&keys)) {
        Ok(array) => Ok(Some(array)),
        Err(error) if error.0 == atoms::resource_limit() => Err(error),
        Err(_) => Ok(None),
    }
}

fn build<'a>(
    env: Env<'a>,
    rows: Term<'a>,
    fields: Vec<(String, DType)>,
    gaps: bool,
    guessed: Option<&[Term<'a>]>,
) -> Result<ArrayRef, InputError> {
    let mut budget = convert::MAX_INPUT_BYTES;
    convert::rows_input(env, rows, fields, gaps, guessed, &mut budget, MAX_ROWS)
}

/// A table of rows, with the types of their values.
pub fn table<'a>(env: Env<'a>, rows: Term<'a>, gaps: bool) -> Result<ArrayRef, InputError> {
    let failed = |code| (code, None, 0);
    let total = rows.list_length().unwrap_or(0);
    if total > FIRST
        && let Some(array) = guessed_table(env, rows, total, gaps)?
    {
        return Ok(array);
    }
    let columns = columns(rows, gaps, usize::MAX).map_err(failed)?;
    let fields = named(&columns, gaps).map_err(failed)?.into_iter();
    let fields = fields.map(|(name, column)| Ok((name, column.values.native(env)?)));
    let fields = fields.collect::<Result<_, _>>().map_err(failed)?;
    build(env, rows, fields, gaps, None)
}

/// An array of a list, with the type of its values.
pub fn list<'a>(env: Env<'a>, values: Term<'a>) -> Result<ArrayRef, (Atom, usize)> {
    let build = |values_type: &Type<'a>| {
        let dtype = values_type.native(env).map_err(|code| (code, 0))?;
        convert::vector_input(values, &dtype, &mut { convert::MAX_INPUT_BYTES })
    };
    if values.list_length().is_ok_and(|total| total > FIRST) {
        let mut first = Type::default();
        if first.add_first(values, FIRST, 1) && first.guessable() {
            match build(&first) {
                Err((code, _)) if code != atoms::resource_limit() => {}
                // Elixir takes values that are too large in parts.
                result => return result,
            }
        }
    }
    let mut all = Type::default();
    if !all.add_all(values, 1) {
        return Err((atoms::schema_mismatch(), 0));
    }
    build(&all)
}

/// The names and dtypes of the columns of rows, or an error if any has none. Elixir finds out why.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_infer_rows<'a>(env: Env<'a>, rows: Term<'a>, gaps: bool) -> Term<'a> {
    guarded(env, || {
        let columns = columns(rows, gaps, usize::MAX)?;
        named(&columns, gaps)?
            .into_iter()
            .map(|(name, column)| Some((name, column.values.dtype(env)?)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(atoms::schema_mismatch)
    })
}

/// The dtype of a list of values, or an error if there is none.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_infer<'a>(env: Env<'a>, values: Term<'a>) -> Term<'a> {
    guarded(env, || {
        let mut column = Type::default();
        let typed = column.add_all(values, 1);
        typed
            .then(|| column.dtype(env))
            .flatten()
            .ok_or_else(atoms::schema_mismatch)
    })
}
