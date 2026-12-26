//! Infers the types of the columns of rows whose keys may differ, in one pass over the rows.
//!
//! Only plain values are typed here. A column of anything else, or of values that do not all have
//! the same type, is left to `Vortex.DType.infer/1`, which also merges types.

use std::collections::HashMap;

use rustler::sys::ERL_NIF_TERM;
use rustler::types::map::MapIterator;
use rustler::{Atom, Binary, Encoder, Env, Term, TermType};

use crate::request::guarded;
use crate::{atoms, convert};

#[derive(Clone, Copy, PartialEq)]
enum Kind<'a> {
    /// No value but nulls so far.
    Empty,
    Bool,
    Integer,
    Float,
    Text,
    Date,
    Time,
    Naive,
    /// With the name of its time zone.
    DateTime(&'a [u8]),
    /// For Elixir to infer.
    Other,
}

struct Column<'a> {
    key: Term<'a>,
    kind: Kind<'a>,
    /// Rows with a value for the key, which may be null.
    seen: usize,
    nullable: bool,
}

/// Finds the column of a key.
#[derive(Default)]
struct Keys<'a> {
    atoms: HashMap<ERL_NIF_TERM, usize>,
    texts: HashMap<&'a [u8], usize>,
}

/// The bytes of a binary, or nothing for other terms, such as bitstrings with a part of a byte.
fn bytes<'a>(term: Term<'a>) -> Option<&'a [u8]> {
    Binary::from_term(term).ok().map(|binary| binary.as_slice())
}

fn kind(value: Term<'_>) -> Kind<'_> {
    match value.get_type() {
        TermType::Integer => Kind::Integer,
        TermType::Float => Kind::Float,
        TermType::Binary if value.is_binary() => Kind::Text,
        TermType::Atom if atoms::true_() == value || atoms::false_() == value => Kind::Bool,
        TermType::Map => calendar(value).unwrap_or(Kind::Other),
        _ => Kind::Other,
    }
}

fn calendar(value: Term<'_>) -> Option<Kind<'_>> {
    let env = value.get_env();
    let module = value.map_get(atoms::__struct__().to_term(env)).ok()?;
    if atoms::date_module() == module {
        Some(Kind::Date)
    } else if atoms::time_module() == module {
        Some(Kind::Time)
    } else if atoms::naive_module() == module {
        Some(Kind::Naive)
    } else if atoms::datetime_module() == module {
        let zone = value.map_get(atoms::time_zone().to_term(env)).ok()?;
        bytes(zone).map(Kind::DateTime)
    } else {
        None
    }
}

impl<'a> Column<'a> {
    fn add(&mut self, value: Term<'a>) {
        self.seen += 1;
        if atoms::nil() == value {
            self.nullable = true;
        } else if self.kind != Kind::Other {
            let kind = kind(value);
            if self.kind == Kind::Empty {
                self.kind = kind;
            } else if self.kind != kind {
                self.kind = Kind::Other;
            }
        }
    }

    /// The dtype without its nullability, or nil when Elixir has to infer it.
    fn dtype(&self, env: Env<'a>) -> Term<'a> {
        match self.kind {
            Kind::Empty | Kind::Other => atoms::nil().encode(env),
            Kind::Bool => atoms::bool().encode(env),
            Kind::Integer => atoms::i64().encode(env),
            Kind::Float => atoms::f64().encode(env),
            Kind::Text => atoms::utf8().encode(env),
            Kind::Date => (atoms::date(), atoms::days()).encode(env),
            Kind::Time => (atoms::time(), atoms::us()).encode(env),
            Kind::Naive => (atoms::timestamp(), atoms::us(), atoms::nil()).encode(env),
            Kind::DateTime(zone) => {
                let zone = if zone == b"Etc/UTC" { b"UTC" } else { zone };
                (atoms::timestamp(), atoms::us(), convert::binary(env, zone)).encode(env)
            }
        }
    }
}

/// The columns in order of first appearance, or an error if a row is not a plain map or a key is
/// neither an atom nor text.
fn columns(rows: Term<'_>) -> Result<(usize, Vec<Column<'_>>), Atom> {
    let mismatch = |_| atoms::schema_mismatch();
    let mut columns: Vec<Column> = Vec::new();
    let mut keys = Keys::default();
    // Also refuses improper lists, on which the iterator below would panic.
    let total = rows.list_length().map_err(mismatch)?;
    for row in rows.into_list_iterator().map_err(mismatch)? {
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
                        if new == convert::MAX_FIELDS {
                            return Err(atoms::resource_limit());
                        }
                        columns.push(Column {
                            key,
                            kind: Kind::Empty,
                            seen: 0,
                            nullable: false,
                        });
                    }
                    index
                }
            };
            columns[index].add(value);
            next = index + 1;
        }
    }
    Ok((total, columns))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_infer_rows<'a>(env: Env<'a>, rows: Term<'a>) -> Term<'a> {
    guarded(env, || {
        columns(rows).map(|(total, columns)| {
            columns
                .iter()
                .map(|column| {
                    let nullable = column.nullable || column.seen < total;
                    (column.key, nullable, column.dtype(env))
                })
                .collect::<Vec<_>>()
        })
    })
}
