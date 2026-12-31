//! Infers the types of a column of values, or of the columns of rows, in one pass.
//!
//! The rules are those by which `Vortex.DType.infer_problem/2` explains a failure: integers and
//! floats become floats, atoms become text, and lists and maps combine what they hold. The order
//! of the values does not matter, so each is added to the type of those before it.

use std::collections::HashMap;

use rustler::sys::{ERL_NIF_TERM, enif_get_double, enif_get_int64, enif_get_list_cell};
use rustler::types::map::MapIterator;
use rustler::{Atom, Binary, Encoder, Env, Term, TermType};

use crate::request::guarded;
use crate::{atoms, convert};

/// Values below this depth are not looked at. No dtype may be as deep, so building an array of
/// them fails, whatever they are.
const DEPTH: usize = 2 * convert::MAX_DEPTH;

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
            (DateTime(zone), DateTime(other)) => return zone == other,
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
        let env = list.get_env();
        let mut rest = list.as_c_arg();
        let mut head: ERL_NIF_TERM = 0;
        // SAFETY: The elements and the rest of a list belong to the same environment.
        while unsafe { enif_get_list_cell(env.as_c_arg(), rest, &mut head, &mut rest) } != 0 {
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
        unsafe { Term::new(env, rest) }.is_empty_list()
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
                let utc = bytes(*zone).is_some_and(|zone| zone == b"Etc/UTC");
                let zone = if utc { "UTC".encode(env) } else { *zone };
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
/// also an error if a row lacks a key.
fn columns(rows: Term<'_>, gaps: bool) -> Result<Vec<Column<'_>>, Atom> {
    let mismatch = |_| atoms::schema_mismatch();
    let mut columns: Vec<Column> = Vec::new();
    let mut keys = Keys::default();
    // Also refuses improper lists, on which the iterator below would panic.
    let total = rows.list_length().map_err(mismatch)?;
    for (number, row) in rows.into_list_iterator().map_err(mismatch)?.enumerate() {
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

/// The keys of rows and their dtypes, or an error if any has none. Elixir finds out why.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_infer_rows<'a>(env: Env<'a>, rows: Term<'a>, gaps: bool) -> Term<'a> {
    guarded(env, || {
        columns(rows, gaps)?
            .iter()
            .map(|column| Some((column.key, column.values.dtype(env)?)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(atoms::schema_mismatch)
    })
}

/// The dtypes of some keys of rows. A row without one of them counts as a null.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_infer_keys<'a>(env: Env<'a>, rows: Term<'a>, keys: Vec<Term<'a>>) -> Term<'a> {
    guarded(env, || {
        let mut columns: Vec<Type> = keys.iter().map(|_| Type::default()).collect();
        rows.list_length().map_err(|_| atoms::schema_mismatch())?;
        for row in rows
            .into_list_iterator()
            .map_err(|_| atoms::schema_mismatch())?
        {
            for (key, column) in keys.iter().zip(&mut columns) {
                match row.map_get(*key) {
                    Ok(value) if !column.add(value, 1) => return Err(atoms::schema_mismatch()),
                    Ok(_) => {}
                    Err(_) => column.nullable = true,
                }
            }
        }
        let dtypes = columns.iter().map(|column| column.dtype(env));
        dtypes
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
