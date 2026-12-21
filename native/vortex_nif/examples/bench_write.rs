//! Plain Rust side of `bench/write.exs`: writes one table with the upstream writer.
//!
//! Usage: bench_write <input.vortex> <output directory> <samples> <row block size>
//!
//! The table is decoded into memory first, once as a single array and once in batches of 65,536
//! rows, and only `write` is timed. Prints `name<TAB>microseconds,...` lines and leaves the last
//! file of each case in place, so that the caller can compare its bytes.

use std::path::Path;
use std::time::Instant;

use vortex::array::stream::{ArrayStreamAdapter, ArrayStreamExt};
use vortex::array::{ArrayRef, IntoArray, RecursiveCanonical, VortexSessionExecute};
use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_nif::engine;

const BATCH_ROWS: usize = 65_536;

fn main() {
    let workers = std::env::var("VORTEX_BENCH_WORKERS")
        .ok()
        .and_then(|workers| workers.parse().ok())
        .unwrap_or(2);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async { tokio::spawn(run()).await.unwrap() });
}

async fn run() {
    let args: Vec<String> = std::env::args().collect();
    let samples: usize = args[3].parse().unwrap();
    let block: usize = args[4].parse().unwrap();
    let session = engine::session();
    let file = engine::open_path(&session, Path::new(&args[1]))
        .await
        .unwrap();
    let array = file
        .scan()
        .unwrap()
        .into_array_stream()
        .unwrap()
        .read_all()
        .await
        .unwrap();
    let array = array
        .execute::<RecursiveCanonical>(&mut session.create_execution_ctx())
        .unwrap()
        .0
        .into_array();
    let batches: Vec<ArrayRef> = (0..array.len())
        .step_by(BATCH_ROWS)
        .map(|start| {
            let end = (start + BATCH_ROWS).min(array.len());
            array.slice(start..end).unwrap()
        })
        .collect();

    for (name, input) in [("one_array", vec![array.clone()]), ("batches", batches)] {
        let path = Path::new(&args[2]).join(format!("rust-{name}.vortex"));
        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let _ = std::fs::remove_file(&path);
            let started = Instant::now();
            let mut options = session.write_options();
            if block != 8192 {
                let strategy = WriteStrategyBuilder::from_session(&session)
                    .with_row_block_size(block)
                    .build();
                options = options.with_strategy(strategy);
            }
            let sink = tokio::fs::File::create(&path).await.unwrap();
            let stream = futures::stream::iter(input.clone().into_iter().map(Ok));
            options
                .write(sink, ArrayStreamAdapter::new(array.dtype().clone(), stream))
                .await
                .unwrap();
            times.push(started.elapsed().as_micros().to_string());
        }
        println!("{name}\t{}", times.join(","));
    }
}
