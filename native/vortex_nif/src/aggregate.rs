//! Sum, minimum and maximum of one projected column, without collecting it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::StreamExt;
use rustler::{Atom, Encoder, Env, LocalPid, ResourceArc, Term};
use vortex::aggregates::{min_max::MinMax, nan_count::nan_count, sum_v2::SumV2};
use vortex::array::aggregate_fn::{Accumulator, DynAccumulator, NumericalAggregateOpts};
use vortex::array::arrays::Primitive;
use vortex::array::arrays::primitive::PrimitiveData;
use vortex::array::stats::{Precision, Stat, StatsProvider};
use vortex::array::{ArrayRef, Canonical, ExecutionCtx, VortexSessionExecute};
use vortex::dtype::half::f16;
use vortex::dtype::{DType, FieldPath, PType};
use vortex::file::VortexFile;
use vortex::mask::{AllOr, Mask};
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

fn slice_has_non_nan<T: Copy>(values: &[T], mask: &Mask, is_nan: impl Fn(T) -> bool) -> bool {
    match mask.bit_buffer() {
        AllOr::All => values.iter().any(|&v| !is_nan(v)),
        AllOr::None => false,
        AllOr::Some(bits) => bits.set_indices().any(|i| !is_nan(values[i])),
    }
}

fn primitive_has_non_nan(prim: &PrimitiveData, mask: &Mask) -> bool {
    match prim.ptype() {
        PType::F16 => slice_has_non_nan(prim.as_slice::<f16>(), mask, |v| v.is_nan()),
        PType::F32 => slice_has_non_nan(prim.as_slice::<f32>(), mask, |v| v.is_nan()),
        PType::F64 => slice_has_non_nan(prim.as_slice::<f64>(), mask, |v| v.is_nan()),
        _ => !mask.all_false(),
    }
}

/// Whether an array holds any value that a sum adds: neither null nor NaN.
pub fn has_number(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<bool, Atom> {
    if array.is_empty() {
        return Ok(false);
    }
    if let Some(scalar) = array.as_constant() {
        if scalar.is_null() {
            return Ok(false);
        }
        if array.dtype().is_float() {
            return Ok(scalar
                .as_primitive()
                .as_::<f64>()
                .is_some_and(|v| !v.is_nan()));
        }
        return Ok(true);
    }
    let valid = array.valid_count(ctx).map_err(read_error)?;
    if valid == 0 || !array.dtype().is_float() {
        return Ok(valid > 0);
    }
    if let Precision::Exact(nans) = array.statistics().get(Stat::NaNCount)
        && let Ok(nans) = usize::try_from(&nans)
    {
        return Ok(nans < valid);
    }
    if let Some(prim) = array.as_opt::<Primitive>() {
        let mask = array
            .validity()
            .and_then(|v| v.execute_mask(array.len(), ctx))
            .map_err(read_error)?;
        return Ok(primitive_has_non_nan(&prim, &mask));
    }
    if let Canonical::Primitive(prim) = array
        .clone()
        .execute::<Canonical>(ctx)
        .map_err(read_error)?
    {
        let mask = prim
            .as_ref()
            .validity()
            .and_then(|v| v.execute_mask(prim.len(), ctx))
            .map_err(read_error)?;
        return Ok(primitive_has_non_nan(&prim, &mask));
    }
    Ok(nan_count(array, ctx).map_err(read_error)? < valid)
}

/// Records whether `batch` contributed at least one non-null non-NaN value to `acc`,
/// avoiding an extra pass whenever the partial sum already proves it.
fn detect_batch_number(
    batch: &ArrayRef,
    acc: &dyn DynAccumulator,
    is_float: bool,
    found_number: &AtomicBool,
    ctx: &mut ExecutionCtx,
) -> Result<(), Atom> {
    if found_number.load(Ordering::Relaxed) {
        return Ok(());
    }
    let partial = acc.final_scalar().map_err(read_error)?;
    if !partial.is_null() {
        if !is_float
            || partial
                .as_primitive()
                .as_::<f64>()
                .is_some_and(|v| v != 0.0 && !v.is_nan())
        {
            found_number.store(true, Ordering::Relaxed);
            return Ok(());
        }
        if has_number(batch, ctx)? {
            found_number.store(true, Ordering::Relaxed);
        }
    } else if !is_float && has_number(batch, ctx)? {
        // Non-float null partial with at least one valid value means overflow.
        found_number.store(true, Ordering::Relaxed);
    }
    Ok(())
}

struct Value(Option<Scalar>);

impl Encoder for Value {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        // `reduce` has checked that the value fits this budget.
        let mut budget = convert::MAX_INPUT_BYTES;
        self.0
            .as_ref()
            .and_then(|scalar| {
                convert::scalar_output(env, scalar, &mut budget, 0, &convert::Style::default()).ok()
            })
            .unwrap_or_else(|| atoms::nil().encode(env))
    }
}

/// An exact extreme or null count of a whole column that the writer stored in the footer.
pub fn stored(file: &VortexFile, column: &str, operation: Atom) -> Option<Scalar> {
    let id = if operation == atoms::min() {
        "vortex.min"
    } else if operation == atoms::max() {
        "vortex.max"
    } else {
        "vortex.null_count"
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

fn new_accumulator(sum: bool, dtype: DType) -> Result<Box<dyn DynAccumulator>, Atom> {
    let options = NumericalAggregateOpts::skip_nans();
    if sum {
        Ok(Box::new(
            Accumulator::try_new(SumV2, options, dtype)
                .map_err(|_| atoms::unsupported_operation())?,
        ))
    } else {
        Ok(Box::new(
            Accumulator::try_new(MinMax, options, dtype)
                .map_err(|_| atoms::unsupported_operation())?,
        ))
    }
}

async fn reduce(
    plan: &Plan,
    file: &VortexFile,
    operation: Atom,
    watch: Arc<Watch>,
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

    let is_float = dtype.is_float();
    let mut accumulator = new_accumulator(sum, dtype.clone())?;
    let found_number = Arc::new(AtomicBool::new(false));
    let workers = tokio::runtime::Handle::current()
        .metrics()
        .num_workers()
        .max(1);

    if workers <= 1 {
        let mut ctx = file.session().create_execution_ctx();
        let mut stream = plan.stream(file, false, Some(1))?;
        while let Some(batch) = stream.next().await {
            watch.begin(Fault::SlowBatch)?;
            let batch = batch.map_err(read_error)?;
            if sum && !found_number.load(Ordering::Relaxed) {
                let mut batch_acc = new_accumulator(true, dtype.clone())?;
                batch_acc.accumulate(&batch, &mut ctx).map_err(read_error)?;
                detect_batch_number(
                    &batch,
                    batch_acc.as_ref(),
                    is_float,
                    &found_number,
                    &mut ctx,
                )?;
                accumulator
                    .merge_from(batch_acc.as_mut())
                    .map_err(read_error)?;
            } else {
                accumulator
                    .accumulate(&batch, &mut ctx)
                    .map_err(read_error)?;
            }
        }
    } else {
        let stream = plan.stream(file, false, Some(workers))?;
        let session = file.session().clone();
        let dtype_map = dtype.clone();
        let found_map = found_number.clone();
        let watch_map = watch.clone();
        let mut partials = stream
            .map(move |batch| {
                let session = session.clone();
                let dtype = dtype_map.clone();
                let found_number = found_map.clone();
                let watch = watch_map.clone();
                async move {
                    let batch = batch.map_err(read_error)?;
                    tokio::spawn(async move {
                        watch.check()?;
                        let mut ctx = session.create_execution_ctx();
                        let mut acc = new_accumulator(sum, dtype)?;
                        acc.accumulate(&batch, &mut ctx).map_err(read_error)?;
                        if sum {
                            detect_batch_number(
                                &batch,
                                acc.as_ref(),
                                is_float,
                                &found_number,
                                &mut ctx,
                            )?;
                        }
                        Ok::<Box<dyn DynAccumulator>, Atom>(acc)
                    })
                    .await
                    .map_err(|_| atoms::internal())?
                }
            })
            .buffer_unordered(workers);

        while let Some(partial) = partials.next().await {
            watch.begin(Fault::SlowBatch)?;
            let mut batch_acc = partial?;
            accumulator
                .merge_from(batch_acc.as_mut())
                .map_err(read_error)?;
        }
    }

    let result = accumulator.finish().map_err(read_error)?;
    let empty = !found_number.load(Ordering::Acquire);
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
        reduce(&plan, &lease, operation, Arc::new(watch))
            .await
            .map(Value)
    })
}
