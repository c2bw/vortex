use crate::request::{caught, guarded};
use rustler::{Atom, Encoder, Env, ResourceArc, Term};
use vortex::array::aggregate_fn::NumericalAggregateOpts;
use vortex::array::arrays::BoolArray;
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::stats::{Precision, Stat, StatsProvider};
use vortex::array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex::compressor::BtrBlocksCompressor;
use vortex::expr::ArrayExprExt;

use crate::{
    Array, EncodedArray, atoms, convert, engine,
    expr::{Compiler, Failure},
    local::engine_error,
    local::read_error,
    nesting, request,
};

#[rustler::nif(schedule = "DirtyCpu")]
fn array_transform(env: Env<'_>, array: ResourceArc<Array>, operation: Atom) -> Term<'_> {
    guarded(env, || transform(array, operation))
}

fn transform(array: ResourceArc<Array>, operation: Atom) -> Result<EncodedArray, Atom> {
    let session = &request::executor()?.session;
    let mut ctx = session.create_execution_ctx();
    let result = if operation == atoms::compress() {
        BtrBlocksCompressor::from_session(session).compress(&array.0, &mut ctx)
    } else if operation == atoms::canonicalize() {
        array
            .0
            .clone()
            .execute::<Canonical>(&mut ctx)
            .map(IntoArray::into_array)
    } else if operation == atoms::compact() {
        crate::compact::compact(array.0.clone(), &mut ctx)
    } else {
        return Err(atoms::unsupported_operation());
    };
    result.map(EncodedArray::new).map_err(read_error)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_compute<'a>(env: Env<'a>, array: ResourceArc<Array>, expression: Term<'a>) -> Term<'a> {
    guarded(env, || evaluate(array, expression))
}

fn evaluate(array: ResourceArc<Array>, expression: Term) -> Result<EncodedArray, Failure> {
    let expression = Compiler::new(array.0.dtype()).compile(expression)?;
    let result = array
        .0
        .clone()
        .apply_bound(&expression)
        .map_err(read_error)?;
    let mut ctx = request::executor()?.session.create_execution_ctx();
    // Evaluate the top operation. A returned column can retain its original encoding.
    let result = result.execute::<ArrayRef>(&mut ctx).map_err(read_error)?;
    Ok(EncodedArray::new(nesting::bounded(result)?))
}

#[rustler::nif]
fn array_slice(env: Env<'_>, array: ResourceArc<Array>, offset: usize, count: usize) -> Term<'_> {
    let length = array.0.len();
    let start = offset.min(length);
    let end = offset.saturating_add(count).min(length);
    guarded(env, || {
        nesting::slice(&array.0, start..end)
            .map(EncodedArray::new)
            .map_err(read_error)
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_take<'a>(
    env: Env<'a>,
    array: ResourceArc<Array>,
    indices: Term<'a>,
    limits: (u64, u64),
) -> Term<'a> {
    guarded(env, || take(array, indices, limits))
}

fn take(
    array: ResourceArc<Array>,
    indices: Term,
    limits: (u64, u64),
) -> Result<EncodedArray, Atom> {
    let indices = crate::scan::decode_indices_fast(indices, limits)?;
    let session = &request::executor()?.session;
    engine::array_take(session, &array.0, indices, limits)
        .map_err(engine_error)
        .and_then(nesting::bounded)
        .map(EncodedArray::new)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_filter(env: Env<'_>, array: ResourceArc<Array>, mask: ResourceArc<Array>) -> Term<'_> {
    guarded(env, || filter(&array.0, mask.0.clone()))
}

/// Keeps the rows for which an expression is true.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_filter_by<'a>(env: Env<'a>, array: ResourceArc<Array>, predicate: Term<'a>) -> Term<'a> {
    guarded(env, || {
        let predicate = Compiler::new(array.0.dtype()).compile(predicate)?;
        let mask = array.0.clone().apply_bound(&predicate);
        filter(&array.0, mask.map_err(read_error)?).map_err(Failure::from)
    })
}

fn filter(array: &ArrayRef, mask: ArrayRef) -> Result<EncodedArray, Atom> {
    if mask.len() != array.len() || !mask.dtype().is_boolean() {
        return Err(atoms::schema_mismatch());
    }
    let mut ctx = request::executor()?.session.create_execution_ctx();
    let mask = mask
        .execute::<BoolArray>(&mut ctx)
        .and_then(|bools| bools.to_mask_fill_null_false(&mut ctx))
        .map_err(read_error)?;
    array
        .filter(mask)
        .map_err(read_error)
        .and_then(nesting::bounded)
        .map(EncodedArray::new)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_reduce(
    env: Env<'_>,
    array: ResourceArc<Array>,
    operation: Atom,
) -> Result<Term<'_>, Atom> {
    caught(|| {
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let array = &array.0;
        let mut budget = convert::MAX_INPUT_BYTES;
        let nulls = |ctx: &mut vortex::array::ExecutionCtx| {
            vortex::aggregates::null_count::null_count(array, ctx).map_err(read_error)
        };
        if operation == atoms::count() || operation == atoms::null_count() {
            let null_count = nulls(&mut ctx)?;
            return Ok(if operation == atoms::count() {
                array.len() - null_count
            } else {
                null_count
            }
            .encode(env));
        }
        if operation == atoms::sum() {
            let null = matches!(array.dtype(), vortex::dtype::DType::Null);
            // An empty column of an unsupported dtype is as unsupported as a full one.
            if !null && !crate::aggregate::has_sum(array.dtype()) {
                return Err(atoms::unsupported_operation());
            }
            if null || array.is_empty() {
                return Ok(atoms::nil().encode(env));
            }
            let sum = vortex::aggregates::sum_v2::sum_v2(array, &mut ctx)
                .map_err(|_| atoms::unsupported_operation())?;
            if sum.is_null() {
                if !crate::aggregate::has_number(array, &mut ctx)? {
                    return Ok(atoms::nil().encode(env));
                }
                return Err(atoms::overflow());
            }
            // Float sum_v2 skips NaNs but treats an all-NaN input as non-empty with sum 0.0.
            // Skip `has_number` completely whenever the float sum is non-zero.
            if array.dtype().is_float()
                && sum.as_primitive().as_::<f64>().is_none_or(|v| v == 0.0)
                && !crate::aggregate::has_number(array, &mut ctx)?
            {
                return Ok(atoms::nil().encode(env));
            }
            return convert::scalar_output(env, &sum, &mut budget, 0, &convert::Style::default());
        }
        if operation == atoms::min() || operation == atoms::max() {
            if !crate::aggregate::has_extrema(array.dtype()) {
                return Err(atoms::unsupported_operation());
            }
            let extrema = vortex::aggregates::min_max::min_max(
                array,
                &mut ctx,
                NumericalAggregateOpts::skip_nans(),
            )
            .map_err(|_| atoms::unsupported_operation())?;
            return match extrema {
                None => Ok(atoms::nil().encode(env)),
                Some(extrema) => {
                    let value = if operation == atoms::min() {
                        extrema.min
                    } else {
                        extrema.max
                    };
                    convert::scalar_output(env, &value, &mut budget, 0, &convert::Style::default())
                }
            };
        }
        Err(atoms::unsupported_operation())
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_stats(env: Env<'_>, array: ResourceArc<Array>) -> Result<Term<'_>, Atom> {
    caught(|| {
        let stats = array.0.statistics();
        let mut budget = convert::MAX_INPUT_BYTES;
        let mut pairs = Vec::new();
        for stat in Stat::all() {
            let (precision, value) = match stats.get(stat) {
                Precision::Exact(value) => (atoms::exact(), value),
                Precision::Inexact(value) => (atoms::inexact(), value),
                Precision::Absent => continue,
            };
            let term =
                convert::scalar_output(env, &value, &mut budget, 0, &convert::Style::default())
                    .unwrap_or_else(|_| atoms::unknown().encode(env));
            pairs.push((stat.to_string(), (precision, term)));
        }
        Term::map_from_pairs(env, &pairs).map_err(|_| atoms::internal())
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn array_tree(
    env: Env<'_>,
    array: ResourceArc<Array>,
    max_depth: usize,
    max_nodes: usize,
) -> Result<Term<'_>, Atom> {
    caught(|| {
        let mut tree = Tree {
            seen: Vec::new(),
            max_depth,
            max_nodes,
        };
        tree.node(env, &array.0, 0)
    })
}

struct Tree {
    seen: Vec<ArrayRef>,
    max_depth: usize,
    max_nodes: usize,
}

impl Tree {
    fn node<'a>(&mut self, env: Env<'a>, array: &ArrayRef, depth: usize) -> Result<Term<'a>, Atom> {
        if let Some(id) = self
            .seen
            .iter()
            .position(|existing| ArrayRef::ptr_eq(existing, array))
        {
            return Term::map_from_pairs(env, &[(atoms::shared(), id)])
                .map_err(|_| atoms::internal());
        }
        if depth > self.max_depth || self.seen.len() >= self.max_nodes {
            return Term::map_from_pairs(env, &[(atoms::truncated(), true)])
                .map_err(|_| atoms::internal());
        }
        let id = self.seen.len();
        self.seen.push(array.clone());
        let mut children = Vec::new();
        for child in array.children_iter() {
            let truncated = self.seen.len() >= self.max_nodes || depth >= self.max_depth;
            children.push(self.node(env, child, depth + 1)?);
            if truncated {
                break;
            }
        }
        let buffer_bytes: u64 = array
            .buffers()
            .iter()
            .map(|buffer| buffer.len() as u64)
            .sum();
        Term::map_from_pairs(
            env,
            &[
                (atoms::id(), id.encode(env)),
                (
                    atoms::encoding(),
                    array.encoding_id().to_string().encode(env),
                ),
                (atoms::length(), array.len().encode(env)),
                (atoms::dtype(), convert::schema(env, array.dtype(), 0)),
                (atoms::estimated_bytes(), buffer_bytes.encode(env)),
                (atoms::children(), children.encode(env)),
            ],
        )
        .map_err(|_| atoms::internal())
    }
}

/// Returns the storage array of an extension array without converting its values.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_extension_storage(env: Env<'_>, array: ResourceArc<Array>) -> Term<'_> {
    guarded(env, || extension_storage(array))
}

fn extension_storage(array: ResourceArc<Array>) -> Result<EncodedArray, Atom> {
    use vortex::array::arrays::extension::ExtensionArrayExt;
    if !matches!(array.0.dtype(), vortex::dtype::DType::Extension(_)) {
        return Err(atoms::unsupported_type());
    }
    let mut ctx = request::executor()?.session.create_execution_ctx();
    match array
        .0
        .clone()
        .execute::<Canonical>(&mut ctx)
        .map_err(read_error)?
    {
        Canonical::Extension(extension) => {
            nesting::bounded(extension.storage_array().clone()).map(EncodedArray::new)
        }
        _ => Err(atoms::internal()),
    }
}

/// Wraps a storage array in an extension dtype whose storage dtype matches it exactly.
#[rustler::nif]
fn array_extension_wrap<'a>(env: Env<'a>, array: ResourceArc<Array>, dtype: Term<'a>) -> Term<'a> {
    guarded(env, || extension_wrap(array, dtype))
}

fn extension_wrap(array: ResourceArc<Array>, dtype: Term) -> Result<EncodedArray, Atom> {
    let vortex::dtype::DType::Extension(ext) = convert::dtype(dtype)? else {
        return Err(atoms::unsupported_type());
    };
    if ext.storage_dtype() != array.0.dtype() {
        return Err(atoms::schema_mismatch());
    }
    vortex::array::arrays::ExtensionArray::try_new(ext, array.0.clone())
        .map(|extension| EncodedArray::new(extension.into_array()))
        .map_err(|_| atoms::schema_mismatch())
}

/// Serializes an expression as an upstream protobuf, type checked against `scope`.
#[rustler::nif(schedule = "DirtyCpu")]
fn expr_to_upstream<'a>(env: Env<'a>, expression: Term<'a>, scope: Term<'a>) -> Term<'a> {
    let result = convert::dtype(scope).and_then(|scope| Compiler::export(&scope, expression));
    result
        .map(|bytes| {
            let mut binary = rustler::NewBinary::new(env, bytes.len());
            binary.as_mut_slice().copy_from_slice(&bytes);
            rustler::Binary::from(binary)
        })
        .encode(env)
}
