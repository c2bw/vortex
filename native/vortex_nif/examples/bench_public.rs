//! Rust layers of `bench/public.exs`, which times public datasets.
//!
//! - `rust`: upstream Vortex, which returns filtered rows as lazy filters over encoded chunks.
//! - `rust_decoded`: upstream, also decoding the selected rows on the workers. Only for filters
//!   and takes: the binding keeps unfiltered reads encoded, as upstream does.
//! - `engine`: the code behind the Elixir binding, without the BEAM.
//!
//! Usage: bench_public <manifest.tsv>, with the format that `bench/public.exs` writes. Prints
//! one line per case and layer: dataset, case, layer, rows, checksum and samples in microseconds.

use std::future::Future;
use std::path::Path;
use std::time::Instant;

use futures::StreamExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::stream::{ArrayStreamAdapter, ArrayStreamExt};
use vortex::array::{ArrayRef, Canonical, IntoArray, RecursiveCanonical, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::dtype::{FieldNames, Nullability};
use vortex::expr::{BoundExpression, bound::pack, col, eq, gt, lit, root, select};
use vortex::file::VortexFile;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;
use vortex_nif::engine;
use vortex_nif::selection::Selection;

const WARMUP: usize = 2;

#[derive(Clone)]
struct Query {
    session: VortexSession,
    file: VortexFile,
    columns: Option<Vec<String>>,
    filter: Option<BoundExpression>,
    indices: Option<Vec<u64>>,
    limits: (u64, u64),
}

impl Query {
    /// The upstream scan, before anything consumes it.
    fn upstream(self) -> vortex::array::stream::SendableArrayStream {
        let mut scan = self.file.scan().unwrap();
        if let Some(columns) = &self.columns {
            let names = FieldNames::from_iter(columns.iter().map(String::as_str));
            scan = scan.with_projection(select(names, root()).bind(self.file.dtype()).unwrap());
        }
        if let Some(filter) = self.filter {
            scan = scan.with_filter(filter);
        }
        if let Some(indices) = self.indices {
            scan =
                scan.with_row_indices(StrictSortedBuffer::try_new(Buffer::from(indices)).unwrap());
        }
        ArrayStreamExt::boxed(scan.into_array_stream().unwrap())
    }

    async fn rust(self) -> ArrayRef {
        self.upstream().read_all().await.unwrap()
    }

    async fn rust_decoded(self) -> ArrayRef {
        let session = self.session.clone();
        let stream = self.upstream();
        let dtype = stream.dtype().clone();
        let batches = stream
            .map(move |batch| {
                let session = session.clone();
                async move {
                    tokio::spawn(async move {
                        let mut ctx = session.create_execution_ctx();
                        let decoded = batch?.execute::<RecursiveCanonical>(&mut ctx)?;
                        Ok(decoded.0.into_array())
                    })
                    .await
                    .unwrap()
                }
            })
            .buffered(tokio::runtime::Handle::current().metrics().num_workers());
        ArrayStreamAdapter::new(dtype, batches)
            .read_all()
            .await
            .unwrap()
    }

    async fn engine(self) -> ArrayRef {
        if let Some(indices) = self.indices {
            let selection = Selection::new(indices, self.file.row_count(), self.limits).unwrap();
            return engine::file_take(&self.session, &self.file, &selection, self.limits)
                .await
                .unwrap();
        }
        let dtype = self.file.dtype();
        let projection = match &self.columns {
            None => root().bind(dtype).unwrap(),
            Some(columns) => pack(
                columns
                    .iter()
                    .map(|name| (name.clone(), col(name.as_str()).bind(dtype).unwrap()))
                    .collect::<Vec<_>>(),
                Nullability::NonNullable,
            ),
        };
        engine::scan_collect(
            &self.file,
            self.filter.as_ref(),
            &projection,
            None,
            None,
            self.limits,
        )
        .await
        .unwrap()
    }
}

/// Sum of the valid values of an f64 column.
fn checksum(session: &VortexSession, array: ArrayRef, column: &str) -> f64 {
    let mut ctx = session.create_execution_ctx();
    let table = array.execute::<Canonical>(&mut ctx).unwrap().into_struct();
    let values = table
        .unmasked_field_by_name(column)
        .unwrap()
        .clone()
        .execute::<Canonical>(&mut ctx)
        .unwrap()
        .into_primitive();
    let valid = values
        .as_ref()
        .validity()
        .unwrap()
        .execute_mask(values.len(), &mut ctx)
        .unwrap();
    values
        .as_slice::<f64>()
        .iter()
        .enumerate()
        .filter(|(row, _)| valid.value(*row))
        .map(|(_, value)| value)
        .sum()
}

async fn time<F: Future<Output = ArrayRef>>(samples: &mut Vec<u128>, run: F) {
    let start = Instant::now();
    let array = run.await;
    samples.push(start.elapsed().as_micros());
    drop(array);
}

fn main() {
    let workers = std::env::var("VORTEX_BENCH_WORKERS")
        .expect("VORTEX_BENCH_WORKERS")
        .parse()
        .unwrap();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
        // On a worker, as in the binding. This thread would otherwise be one more.
        .block_on(async { tokio::spawn(run()).await.unwrap() });
}

async fn run() {
    let manifest = std::fs::read_to_string(std::env::args().nth(1).expect("manifest")).unwrap();
    let session = engine::session();
    let mut limits = (0, 0);
    let mut samples = 0;
    let mut open: Option<(String, String, VortexFile)> = None;

    for line in manifest.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        match parts[..] {
            ["LIMITS", rows, bytes] => limits = (rows.parse().unwrap(), bytes.parse().unwrap()),
            ["SAMPLES", count] => samples = count.parse().unwrap(),
            ["FILE", dataset, path, sum] => {
                let file = engine::open_path(&session, Path::new(path)).await.unwrap();
                open = Some((dataset.into(), sum.into(), file));
            }
            ["CASE", case, columns, filter, indices] => {
                let (dataset, sum, file) = open.as_ref().expect("FILE before CASE");
                let filter = match filter.split(':').collect::<Vec<_>>()[..] {
                    ["-"] => None,
                    ["gt", name, value] => Some(gt(col(name), lit(value.parse::<f64>().unwrap()))),
                    ["eq", name, value] => Some(eq(col(name), lit(value))),
                    _ => panic!("unknown filter: {filter}"),
                };
                let query = Query {
                    session: session.clone(),
                    file: file.clone(),
                    columns: (columns != "-")
                        .then(|| columns.split(',').map(str::to_string).collect()),
                    filter: filter.map(|filter| filter.bind(file.dtype()).unwrap()),
                    indices: (indices != "-").then(|| {
                        let text = std::fs::read_to_string(indices).unwrap();
                        text.lines().map(|row| row.parse().unwrap()).collect()
                    }),
                    limits,
                };

                let sparse = query.filter.is_some() || query.indices.is_some();
                let mut times = [Vec::new(), Vec::new(), Vec::new()];
                for _ in 0..WARMUP + samples {
                    time(&mut times[0], query.clone().rust()).await;
                    if sparse {
                        time(&mut times[1], query.clone().rust_decoded()).await;
                    }
                    time(&mut times[2], query.clone().engine()).await;
                }
                for (layer, times) in ["rust", "rust_decoded", "engine"].into_iter().zip(times) {
                    if times.is_empty() {
                        continue;
                    }
                    let query = query.clone();
                    let array = match layer {
                        "rust" => query.rust().await,
                        "rust_decoded" => query.rust_decoded().await,
                        _ => query.engine().await,
                    };
                    let rows = array.len();
                    let sum = checksum(&session, array, sum);
                    let times: Vec<_> = times[WARMUP..].iter().map(u128::to_string).collect();
                    println!(
                        "{dataset}\t{case}\t{layer}\t{rows}\t{sum:?}\t{}",
                        times.join(",")
                    );
                }
            }
            _ => panic!("unknown manifest line: {line}"),
        }
    }
}
