//! Sum, minimum and maximum of one projected column, without collecting it.

use futures::StreamExt;
use rustler::{Atom, Encoder, Env, LocalPid, ResourceArc, Term};
use vortex::aggregates::{min_max::MinMax, nan_count::nan_count, sum_v2::SumV2};
use vortex::array::aggregate_fn::{Accumulator, DynAccumulator, NumericalAggregateOpts};
use vortex::array::stats::Precision;
use vortex::array::{ArrayRef, ExecutionCtx, VortexSessionExecute};
use vortex::dtype::{DType, FieldPath};
use vortex::file::VortexFile;
use vortex::scalar::Scalar;

use crate::hooks::Fault;
use crate::local::read_error;
use crate::request::Watch;
use crate::scan::Plan;
use crate::{atoms, convert, request};

/// Whether the native engine orders values of a dtype.
pub fn has_extrema(dtype: &DType) -> bool {
    match dtype {
        DType::Extension(ext) => has_extrema(ext.storage_dtype()),
        DType::Null
        | DType::Bool(_)
        | DType::Primitive(..)
        | DType::Decimal(..)
        | DType::Utf8(_)
        | DType::Binary(_) => true,
        _ => false,
    }
}

/// Whether the native engine adds values of a dtype.
pub fn has_sum(dtype: &DType) -> bool {
    Accumulator::try_new(SumV2, NumericalAggregateOpts::skip_nans(), dtype.clone()).is_ok()
}

/// Whether an array holds any value that a sum adds: neither null nor NaN.
pub fn has_number(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<bool, Atom> {
    let valid = array.valid_count(ctx).map_err(read_error)?;
    if valid == 0 || !array.dtype().is_float() {
        return Ok(valid > 0);
    }
    Ok(nan_count(array, ctx).map_err(read_error)? < valid)
}

struct Value(Option<Scalar>);

impl Encoder for Value {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        // `reduce` has checked that the value fits this budget.
        let mut budget = convert::MAX_INPUT_BYTES;
        self.0
            .as_ref()
            .and_then(|scalar| convert::scalar_output(env, scalar, &mut budget, 0).ok())
            .unwrap_or_else(|| atoms::nil().encode(env))
    }
}

/// An exact extreme of a whole column that the writer stored in the footer.
fn stored(file: &VortexFile, column: &str, operation: Atom) -> Option<Scalar> {
    let id = if operation == atoms::min() {
        "vortex.min"
    } else {
        "vortex.max"
    };
    let path = FieldPath::from_name(column);
    let (aggregates, _) = file.file_stats()?.get_by_path(&path)?;
    aggregates
        .iter()
        .find(|stat| stat.aggregate_fn().id().as_ref() == id)
        .and_then(|stat| match stat.value() {
            Precision::Exact(value) if !value.is_null() => Some(value.clone()),
            _ => None,
        })
}

async fn reduce(
    plan: &Plan,
    file: &VortexFile,
    operation: Atom,
    watch: &Watch,
) -> Result<Option<Scalar>, Atom> {
    let dtype = plan.dtype().clone();
    let sum = operation == atoms::sum();
    if matches!(dtype, DType::Null) {
        return Ok(None);
    }
    if !sum && !has_extrema(&dtype) {
        return Err(atoms::unsupported_operation());
    }
    if !sum
        && let Some(column) = plan.whole_column()
        && let Some(value) = stored(file, column, operation)
    {
        return Ok(Some(value));
    }

    let options = NumericalAggregateOpts::skip_nans();
    let mut accumulator: Box<dyn DynAccumulator> = if sum {
        Box::new(
            Accumulator::try_new(SumV2, options, dtype)
                .map_err(|_| atoms::unsupported_operation())?,
        )
    } else {
        Box::new(
            Accumulator::try_new(MinMax, options, dtype)
                .map_err(|_| atoms::unsupported_operation())?,
        )
    };
    let mut ctx = file.session().create_execution_ctx();
    let mut stream = plan.stream(file, false, None)?;
    // A null sum of some values means an overflow.
    let mut empty = true;
    while let Some(batch) = stream.next().await {
        watch.begin(Fault::SlowBatch)?;
        let batch = batch.map_err(read_error)?;
        if sum && empty {
            empty = !has_number(&batch, &mut ctx)?;
        }
        accumulator
            .accumulate(&batch, &mut ctx)
            .map_err(read_error)?;
    }
    let result = accumulator.finish().map_err(read_error)?;
    if sum && empty {
        return Ok(None);
    }
    if result.is_null() {
        return if sum {
            Err(atoms::overflow())
        } else {
            Ok(None)
        };
    }
    if sum {
        return Ok(Some(result));
    }
    let field = usize::from(operation == atoms::max());
    let value = result
        .as_struct()
        .field_by_idx(field)
        .ok_or_else(atoms::internal)?;
    if value.approx_nbytes() + 64 > convert::MAX_INPUT_BYTES {
        return Err(atoms::resource_limit());
    }
    Ok(Some(value))
}

#[rustler::nif]
fn scan_reduce(
    env: Env,
    plan: ResourceArc<Plan>,
    operation: Atom,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let lease = plan.lease()?;
    request::submit_watched(env, owner, timeout, |watch| async move {
        reduce(&plan, &lease, operation, &watch).await.map(Value)
    })
}
