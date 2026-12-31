use std::collections::HashMap;

use crate::convert::Style;
use crate::request::{caught, guarded};
use crate::structs::Templates;
use rustler::{Atom, Encoder, Env, ResourceArc, Term};
use vortex::array::arrays::chunked::ChunkedArraySlotsExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::{Chunked, ChunkedArray, Struct, StructArray};
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::dtype::{DType, Nullability};
use vortex::expr::{self, ArrayExprExt};

use crate::{Array, EncodedArray, atoms, convert, engine, infer, nesting, request};

pub type InputError = (Atom, Option<String>, usize);

/// Builds an array of a list. Without a dtype, it is inferred.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_from_list<'a>(env: Env<'a>, values: Term<'a>, dtype: Term<'a>) -> Term<'a> {
    if atoms::nil() == dtype {
        return guarded(env, || {
            infer::list(env, values)
                .map(EncodedArray::new)
                .map_err(|(code, index)| (code, None::<String>, index))
        });
    }
    let result = convert::dtype(dtype)
        .map_err(|code| (code, None::<String>, 0))
        .and_then(|dtype| {
            let mut budget = convert::MAX_INPUT_BYTES;
            convert::vector_input(values, &dtype, &mut budget)
                .map(EncodedArray::new)
                .map_err(|(code, index)| (code, None, index))
        });
    result.encode(env)
}

fn decode_row_schema(schema: Term) -> Result<Vec<(String, DType)>, InputError> {
    if schema.is_list() {
        let len = schema
            .list_length()
            .map_err(|_| (atoms::schema_mismatch(), None, 0))?;
        if len > convert::MAX_FIELDS {
            return Err((atoms::resource_limit(), None, 0));
        }
        let entries: Vec<(String, Term)> = schema
            .decode()
            .map_err(|_| (atoms::schema_mismatch(), None, 0))?;
        let mut fields = Vec::with_capacity(entries.len());
        for (name, dtype_term) in entries {
            let dtype = convert::dtype(dtype_term).map_err(|code| (code, Some(name.clone()), 0))?;
            fields.push((name, dtype));
        }
        Ok(fields)
    } else {
        let dtype = convert::dtype(schema).map_err(|code| (code, None, 0))?;
        let Some(fields) = engine::schema_fields(&dtype) else {
            return Err((atoms::schema_mismatch(), None, 0));
        };
        Ok(fields
            .map(|(name, child)| (name.to_string(), child))
            .collect())
    }
}

/// Builds a table of rows. Without a schema, it is inferred.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_from_rows<'a>(
    env: Env<'a>,
    rows: Term<'a>,
    schema: Term<'a>,
    missing_nil: bool,
) -> Term<'a> {
    guarded(env, || {
        if atoms::nil() == schema {
            return infer::table(env, rows, missing_nil).map(EncodedArray::new);
        }
        let fields = decode_row_schema(schema)?;
        let mut budget = convert::MAX_INPUT_BYTES;
        convert::rows_input(
            env,
            rows,
            fields,
            missing_nil,
            false,
            &mut budget,
            1_000_000,
        )
        .map(EncodedArray::new)
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_from_columns<'a>(env: Env<'a>, columns: Vec<(String, Term<'a>, Term<'a>)>) -> Term<'a> {
    from_columns(columns).encode(env)
}

fn from_columns(columns: Vec<(String, Term, Term)>) -> Result<EncodedArray, InputError> {
    let mut budget = convert::MAX_INPUT_BYTES;
    let mut fields = Vec::with_capacity(columns.len());
    let mut names = std::collections::HashSet::with_capacity(columns.len());
    for (name, dtype, values) in columns {
        if !names.insert(name.clone()) || name.len() > 4096 {
            return Err((atoms::schema_mismatch(), None, 0));
        }
        let dtype = convert::dtype(dtype).map_err(|code| (code, Some(name.clone()), 0))?;
        let values = if let Ok(array) = values.decode::<ResourceArc<Array>>() {
            if array.0.dtype() != &dtype {
                return Err((atoms::schema_mismatch(), Some(name), 0));
            }
            array.0.clone()
        } else {
            convert::vector_input(values, &dtype, &mut budget)
                .map_err(|(code, index)| (code, Some(name.clone()), index))?
        };
        fields.push((name, values));
    }
    let array = if fields.is_empty() {
        StructArray::new_fieldless_with_len(0)
    } else {
        let length = fields[0].1.len();
        let (names, children): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
        StructArray::try_new(
            vortex::dtype::FieldNames::from_iter(names.iter().map(String::as_str)),
            children,
            length,
            Nullability::NonNullable.into(),
        )
        .map_err(|_| (atoms::schema_mismatch(), None, 0))?
    };
    let array = nesting::bounded(array.into_array()).map_err(|code| (code, None, 0))?;
    Ok(EncodedArray::new(array))
}

#[rustler::nif]
fn array_field(array: ResourceArc<Array>, name: String) -> Result<EncodedArray, Atom> {
    caught(|| field(&array.0, &name).map(EncodedArray::new))
}

/// A top-level field of a table, as it is stored where that is possible.
fn field(array: &ArrayRef, name: &str) -> Result<ArrayRef, Atom> {
    let dtype = array.dtype();
    let Some(struct_fields) = dtype.as_struct_fields_opt() else {
        return Err(atoms::invalid_expression());
    };
    let Some(idx) = struct_fields.find(name) else {
        return Err(atoms::invalid_expression());
    };

    if !dtype.is_nullable() {
        if let Some(struct_arr) = array.as_opt::<Struct>()
            && let Some(field) = struct_arr.unmasked_field_opt(idx)
        {
            return Ok(field.clone());
        }
        if let Some(chunked) = array.as_opt::<Chunked>() {
            let chunks = ChunkedArraySlotsExt::chunks(chunked);
            if chunks.iter().all(|c| c.is::<Struct>()) {
                let field_dtype = struct_fields
                    .field_by_index(idx)
                    .ok_or_else(atoms::invalid_expression)?;
                if chunks.len() == 1
                    && let Some(s) = chunks[0].as_opt::<Struct>()
                    && let Some(f) = s.unmasked_field_opt(idx)
                {
                    return Ok(f.clone());
                }
                let mut field_chunks = Vec::with_capacity(chunks.len());
                for chunk in chunks.iter() {
                    let s = chunk.as_opt::<Struct>().ok_or_else(atoms::internal)?;
                    let f = s.unmasked_field_opt(idx).ok_or_else(atoms::internal)?;
                    field_chunks.push(f.clone());
                }
                let combined = ChunkedArray::try_new(field_chunks, field_dtype)
                    .map(IntoArray::into_array)
                    .map_err(crate::local::read_error)?;
                return Ok(combined);
            }
        }
    }

    let expression = expr::get_item(name, expr::root())
        .bind(dtype)
        .map_err(|_| atoms::invalid_expression())?;
    let mut ctx = request::executor()?.session.create_execution_ctx();
    array
        .clone()
        .apply_bound(&expression)
        .and_then(|child| child.execute::<ArrayRef>(&mut ctx))
        .map_err(crate::local::read_error)
}

#[rustler::nif]
fn array_info(env: Env<'_>, array: ResourceArc<Array>) -> (usize, Term<'_>, Term<'_>, u64) {
    let encoding_id = array.0.encoding_id();
    let encoding: &str = encoding_id.as_ref();
    (
        array.0.len(),
        convert::schema(env, array.0.dtype(), 0),
        encoding.encode(env),
        array.nbytes(),
    )
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_at(
    env: Env<'_>,
    array: ResourceArc<Array>,
    index: usize,
    budget: usize,
    uuid_text: bool,
) -> Result<Term<'_>, Atom> {
    caught(|| {
        if index >= array.0.len() {
            return Err(atoms::out_of_bounds());
        }
        let session = &request::executor()?.session;
        let scalar = array
            .0
            .execute_scalar(index, &mut session.create_execution_ctx())
            .map_err(crate::local::read_error)?;
        let style = Style {
            uuid_text,
            ..Style::default()
        };
        convert::scalar_output(env, &scalar, &mut { budget }, 0, &style)
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_values(
    env: Env<'_>,
    array: ResourceArc<Array>,
    limits: (usize, usize),
    structs: Option<Templates>,
    keys: HashMap<String, Atom>,
) -> Result<(Term<'_>, bool), Atom> {
    caught(|| {
        if array.0.len() > limits.0 || array.0.len() > limits.1 / 32 {
            return Err(atoms::resource_limit());
        }
        let mut budget = limits.1;
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let style = Style {
            uuid_text: structs.is_some(),
            keys,
        };
        values(
            env,
            &array.0,
            &style,
            structs.as_ref(),
            &mut budget,
            &mut ctx,
        )
    })
}

/// Encodes each element of `array` into a BEAM list, charging `budget` for every term. Also says
/// whether dates, times and decimals are structs. If not, Elixir has to make them.
fn values<'a>(
    env: Env<'a>,
    array: &ArrayRef,
    style: &Style,
    structs: Option<&Templates>,
    budget: &mut usize,
    ctx: &mut ExecutionCtx,
) -> Result<(Term<'a>, bool), Atom> {
    let array = resolve_lazy(array, ctx)?;
    let mut encode = |structs: Option<&Templates>| {
        let mut remaining = *budget;
        let list = crate::output::list_term(env, &array, ctx, &mut remaining, style, structs)?;
        Ok((list, remaining))
    };
    let mut made = structs.is_some();
    let mut result = encode(structs);
    if made && result.as_ref().is_err_and(|code| *code == atoms::inexact()) {
        // Elixir skips such a value if it is below a null, and says what is wrong if not.
        made = false;
        result = encode(None);
    }
    match result {
        Ok((list, remaining)) => {
            *budget = remaining;
            Ok((list, made))
        }
        // The columnar pass also charges values below null parents, so the exact pass decides.
        Err(code) if code == atoms::resource_limit() => {
            crate::output::probe_list(env, &array, style, budget, 0, ctx).map(|list| (list, false))
        }
        Err(code) => Err(code),
    }
}

/// Extracts the selected struct fields straight into column lists with one cumulative
/// budget. Each field is projected natively, so no intermediate row maps are built. A
/// null parent row yields `nil` in every column at that position.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_columns<'a>(
    env: Env<'a>,
    array: ResourceArc<Array>,
    selected: Option<Vec<String>>,
    limits: (usize, usize),
    structs: Option<Templates>,
) -> Result<Term<'a>, Atom> {
    caught(|| {
        let fields = engine::schema_fields(array.0.dtype()).ok_or_else(atoms::unsupported_type)?;
        let names: Vec<String> = match selected {
            None => fields.map(|(name, _)| name.to_string()).collect(),
            Some(names) => {
                let available: std::collections::HashSet<&str> =
                    fields.map(|(name, _)| name).collect();
                let mut seen = std::collections::HashSet::with_capacity(names.len());
                if names
                    .iter()
                    .any(|name| !available.contains(name.as_str()) || !seen.insert(name.as_str()))
                {
                    return Err(atoms::schema_mismatch());
                }
                names
            }
        };
        let rows = array.0.len();
        let cells = rows
            .checked_mul(names.len())
            .ok_or_else(atoms::resource_limit)?;
        if rows > limits.0 || cells > limits.1 / 32 {
            return Err(atoms::resource_limit());
        }
        let mut budget = limits.1;
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let style = Style {
            uuid_text: structs.is_some(),
            ..Style::default()
        };
        let mut columns = Vec::with_capacity(names.len());
        for name in names {
            let child = field(&array.0, &name)?;
            let (encoded, made) =
                values(env, &child, &style, structs.as_ref(), &mut budget, &mut ctx)?;
            columns.push((name, encoded, made));
        }
        Ok(columns.encode(env))
    })
}

/// Executes a tree that still holds lazy scalar functions (an evaluated expression) in one
/// columnar pass. A per-row probe would otherwise evaluate the function once per row; LIKE,
/// for example, would compile its pattern for every value. Other trees are probed as stored.
pub fn resolve_lazy(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
    use vortex::array::arrays::scalar_fn::AnyScalarFn;
    let mut pending = vec![array.clone()];
    let mut budget = 4096usize;
    let mut lazy = false;
    while let Some(node) = pending.pop() {
        if node.is::<AnyScalarFn>() {
            lazy = true;
            break;
        }
        budget = budget.saturating_sub(1);
        if budget == 0 {
            break;
        }
        pending.extend(node.children());
    }
    if !lazy {
        return Ok(array.clone());
    }
    array
        .clone()
        .execute::<vortex::array::RecursiveCanonical>(ctx)
        .map(|canonical| canonical.0.into_array())
        .map_err(crate::local::read_error)
}
