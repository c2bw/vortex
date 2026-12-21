//! M2.1 stage-by-stage profiler and isolated old-vs-new logical-size benchmark.
//!
//! Compares a fixed-width control dataset and the 7-column benchmark dataset across
//! sorted-unique, shuffled, and duplicate-heavy 100k selections, breaking down each phase
//! (Selection::new, scan+collect unique, old check_logical_scalar vs new columnar check_logical,
//! and inverse restoration).
//!
//! Usage:
//!   cargo run --release --offline --locked --example bench_m2_selection

use std::time::Instant;

use vortex::array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex::array::stream::ArrayStreamExt;
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray};
use vortex::buffer::Buffer;
use vortex::dtype::{FieldNames, Nullability};
use vortex::file::WriteOptionsSessionExt;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex_nif::engine;
use vortex_nif::selection::{Selection, check_logical_scalar, check_logical_weights};

fn build_dataset(rows: usize, include_utf8: bool) -> ArrayRef {
    let ids: Vec<u64> = (0..rows as u64).collect();
    let ts_sorted: Vec<i64> = ids
        .iter()
        .map(|&i| 1_700_000_000_000 + (i as i64) * 10)
        .collect();
    let ts_shuf: Vec<i64> = ids
        .iter()
        .map(|&i| 1_700_000_000_000 + ((i.wrapping_mul(2_654_435_761)) % rows as u64) as i64 * 10)
        .collect();
    let status: Vec<u16> = ids
        .iter()
        .map(|&id| match id % 1000 {
            0 => 599,
            1..=9 => 503,
            10..=499 => 302,
            _ => 200,
        })
        .collect();
    let duration: Vec<Option<u32>> = ids
        .iter()
        .map(|&i| {
            if i % 10 == 0 {
                None
            } else {
                Some(((i * 13) % 5000) as u32)
            }
        })
        .collect();
    let noise: Vec<u64> = ids
        .iter()
        .map(|&i| {
            i.wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(20261220)
                % 1_000_000_000_000
        })
        .collect();

    let mut names = vec!["id", "ts_sorted", "ts_shuffled", "status", "duration_ms"];
    let mut fields = vec![
        PrimitiveArray::new(Buffer::from_iter(ids), Validity::NonNullable).into_array(),
        PrimitiveArray::new(Buffer::from_iter(ts_sorted), Validity::NonNullable).into_array(),
        PrimitiveArray::new(Buffer::from_iter(ts_shuf), Validity::NonNullable).into_array(),
        PrimitiveArray::new(Buffer::from_iter(status), Validity::NonNullable).into_array(),
        PrimitiveArray::from_option_iter(duration).into_array(),
    ];

    if include_utf8 {
        let pool: Vec<String> = (0..16)
            .map(|i| format!("service-region-zone-{i}-{}", "a".repeat(32)))
            .collect();
        let payload =
            VarBinViewArray::from_iter_str((0..rows).map(|i| pool[i % pool.len()].as_str()))
                .into_array();
        names.push("payload");
        fields.push(payload);
    }

    names.push("noise");
    fields.push(PrimitiveArray::new(Buffer::from_iter(noise), Validity::NonNullable).into_array());

    StructArray::try_new(
        FieldNames::from_iter(names),
        fields,
        rows,
        Nullability::NonNullable.into(),
    )
    .unwrap()
    .into_array()
}

fn median_us(mut xs: Vec<u64>) -> f64 {
    xs.sort_unstable();
    let n = xs.len();
    if n.is_multiple_of(2) {
        (xs[n / 2 - 1] as f64 + xs[n / 2] as f64) / 2.0
    } else {
        xs[n / 2] as f64
    }
}

async fn profile_case(
    label: &str,
    session: &vortex::session::VortexSession,
    file: &vortex::file::VortexFile,
    indices: &[u64],
    iters: usize,
) {
    let limits = (1_000_000u64, 512 * 1024 * 1024u64);
    let mut t_sel = Vec::with_capacity(iters);
    let mut t_scan = Vec::with_capacity(iters);
    let mut t_old_check = Vec::with_capacity(iters);
    let mut t_new_check = Vec::with_capacity(iters);
    let mut t_restore = Vec::with_capacity(iters);

    let mut last_unique_len = 0usize;
    let mut last_old_probes = 0u64;
    let mut last_new_probes = 0u64;
    let mut last_logical_bytes = 0u64;
    let mut last_temp_bytes = 0usize;
    let mut last_out_bytes = 0u64;

    for _ in 0..iters {
        let s0 = Instant::now();
        let sel = Selection::new(indices.to_vec(), file.row_count(), limits).unwrap();
        t_sel.push(s0.elapsed().as_micros() as u64);
        last_unique_len = sel.sorted.len();

        let s1 = Instant::now();
        let sb = StrictSortedBuffer::try_new(sel.sorted.clone()).unwrap();
        let stream = ArrayStreamExt::boxed(
            file.scan()
                .unwrap()
                .with_row_indices(sb)
                .into_array_stream()
                .unwrap(),
        );
        let unique = engine::collect_bounded(stream, limits.0, limits.1, None)
            .await
            .unwrap();
        t_scan.push(s1.elapsed().as_micros() as u64);

        let s2 = Instant::now();
        let old_st = check_logical_scalar(session, &unique, sel.weights(), limits.1, None).unwrap();
        t_old_check.push(s2.elapsed().as_micros() as u64);
        last_old_probes = old_st.scalar_probes;

        let s3 = Instant::now();
        let new_st =
            check_logical_weights(session, &unique, sel.weights(), limits.1, None).unwrap();
        t_new_check.push(s3.elapsed().as_micros() as u64);
        last_new_probes = new_st.scalar_probes;
        last_logical_bytes = new_st.logical_bytes;
        last_temp_bytes = new_st.temp_bytes_allocated;
        assert_eq!(old_st.logical_bytes, new_st.logical_bytes);

        let s4 = Instant::now();
        let out = sel.restore(session, unique, limits.1).unwrap();
        t_restore.push(s4.elapsed().as_micros() as u64);
        last_out_bytes = out.nbytes();
    }

    let old_ms = median_us(t_old_check) / 1000.0;
    let new_ms = median_us(t_new_check) / 1000.0;
    let speedup = old_ms / new_ms.max(0.001);

    println!(
        "{label:<26} | sel={:>6} uniq={:>6} | new={:>5.2}ms scan={:>5.2}ms old_chk={:>6.2}ms new_chk={:>5.3}ms ({:>7.1}x) restore={:>5.2}ms | probes old={} new={} temp={}B logical={}B out={}B",
        indices.len(),
        last_unique_len,
        median_us(t_sel) / 1000.0,
        median_us(t_scan) / 1000.0,
        old_ms,
        new_ms,
        speedup,
        median_us(t_restore) / 1000.0,
        last_old_probes,
        last_new_probes,
        last_temp_bytes,
        last_logical_bytes,
        last_out_bytes
    );
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let session = engine::session();
    let rows = 1_000_000usize;
    let dir = tempfile::tempdir().unwrap();

    let fixed_path = dir.path().join("fixed_6col.vortex");
    let mixed_path = dir.path().join("mixed_7col.vortex");

    let fixed_arr = build_dataset(rows, false);
    let mut f1 = tokio::fs::File::create(&fixed_path).await.unwrap();
    session
        .write_options()
        .write(&mut f1, fixed_arr.to_array_stream())
        .await
        .unwrap();

    let mixed_arr = build_dataset(rows, true);
    let mut f2 = tokio::fs::File::create(&mixed_path).await.unwrap();
    session
        .write_options()
        .write(&mut f2, mixed_arr.to_array_stream())
        .await
        .unwrap();

    let fixed_file = engine::open_path(&session, &fixed_path).await.unwrap();
    let mixed_file = engine::open_path(&session, &mixed_path).await.unwrap();

    let sorted_100k: Vec<u64> = (0..100_000u64).map(|i| i * 10).collect();
    let mut shuffled_100k = sorted_100k.clone();
    shuffled_100k.reverse();
    let dups_100k: Vec<u64> = (0..100_000u64).map(|i| (i % 1000) * 1000).collect();

    println!("=== M2.1 Stage Attribution & Old-vs-New Logical Check (1M rows, 5 trials) ===");
    profile_case(
        "fixed_6col_sorted_100k",
        &session,
        &fixed_file,
        &sorted_100k,
        5,
    )
    .await;
    profile_case(
        "mixed_7col_sorted_100k",
        &session,
        &mixed_file,
        &sorted_100k,
        5,
    )
    .await;
    profile_case(
        "mixed_7col_reverse_100k",
        &session,
        &mixed_file,
        &shuffled_100k,
        5,
    )
    .await;
    profile_case("mixed_7col_dups_100k", &session, &mixed_file, &dups_100k, 5).await;
}
