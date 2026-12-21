# Vortex 0.1.0 Performance Report (M1–M3)

## Candidate & Provenance

- **Commit**: `d1f8269`; executable inputs SHA-256 `fc5599fddffb628f99e5d3b7fd1c8a57e616ebd9b2cefe8d10631a5c62bdd042`
- **Release NIF (`priv/native/vortex_nif.so`)**: `ad37f7aa54612d12a2d4fb225667bd7f9161f60f35cf82b79eee9e5e4e98679f` (68,029,016 bytes, stripped, `MIX_ENV=prod`)
- **Lockfiles**: `mix.lock` `baa386476958...`, `Cargo.lock` `54899d375dfc...`
- **Pins**: Vortex `0.97.0`, Arrow Rust `60.2.0`, Rustler `0.38.0`
- **Host / Toolchain**: Linux x86-64, Intel Xeon Gold 5118 (24 cores, 24 normal / 24 dirty CPU schedulers), Elixir `1.20.2` / OTP `29.0.4`, `rustc 1.97.1 (8bab26f4f 2026-07-14)`
- **Raw artifacts**:
  - Historical baseline (pre-M1): [`qualification-linux-x86_64.json`](qualification-linux-x86_64.json)
  - The reports of the stages in between (M1 to M3) are in the git history, at `2e8cd47`
  - Final candidate 1M rows (seed `20261220`, 10,290,704 B, `sha256=80dd602240f5...`): [`ABCD_FINAL_1M.md`](ABCD_FINAL_1M.md), [`abcd-final-1m-linux-x86_64.json`](abcd-final-1m-linux-x86_64.json)
  - Final candidate 10M rows (seed `20261220`, 106,546,152 B, `sha256=d1e1ebbe7371...`): [`ABCD_FINAL_10M.md`](ABCD_FINAL_10M.md), [`abcd-final-10m-linux-x86_64.json`](abcd-final-10m-linux-x86_64.json)

## Update: the library has its own allocator (`7b5f3a8`)

Most of the time between layers B and C was page faults: the BEAM tunes glibc to return large
free blocks to the OS at once, so every scan mapped its buffers in again (about 26,000 faults for
a 10M-row scan). The 1M and 10M tables also include faster index sorting and compaction, and run the Elixir samples in
their own process. The 100M table predates those. Since `7b5f3a8` the native library allocates with mimalloc, eager scans and takes use
upstream's default of four splits per core instead of one, and a background task returns free
memory to the OS when work stops. Layer A also uses mimalloc and the default read limit, and every
layer now releases each result before the next sample. The tables further down were measured at
`d1f8269`; the `ABCD_FINAL` files now hold the results below.

### 1M rows (medians in ms, 30 samples)

| Case | Rust (A) | Rust, decoded | Rust, our engine (B) | Elixir (C) | C/A | As Elixir lists (D) | C faults per call |
|---|---:|---:|---:|---:|---:|---:|---:|
| `full_scan` | 3.05 | – | 2.72 | 3.09 | 1.01x | – | 50 |
| `proj_2col` | 0.67 | – | 0.68 | 1.02 | 1.52x | 63.50 | 14 |
| `select_0_1pct` | 1.49 | – | 1.62 | 1.95 | 1.31x | 2.05 | 1 |
| `select_1pct` | 1.32 | – | 1.45 | 1.71 | 1.30x | 2.38 | 9 |
| `select_50pct` | 1.62 | – | 1.60 | 1.55 | 0.96x | 30.82 | 17 |
| `count_1pct` | 0.67 | – | 0.69 | 0.99 | 1.48x | – | 0 |
| `take_10` | 2.31 | 2.61 | 2.77 | 3.29 | 1.42x | 3.85 | 23 |
| `take_1000` | 2.55 | 2.94 | 3.26 | 3.49 | 1.37x | 4.73 | 7 |
| `take_100000` | 4.24 | 5.38 | 5.33 | 6.93 | 1.63x | 34.65 | 84 |
| `take_100000_shuffled` | 12.45 | 8.00 | 8.47 | 11.00 | 0.88x | – | 57 |
| `take_100000_dups` | 6.45 | 4.86 | 6.44 | 8.37 | 1.30x | – | 38 |
| `scan_limit_1000` | 1.33 | – | 1.39 | 1.59 | 1.20x | 1.85 | 0 |
| `take_100000_reverse` | 9.15 | 6.03 | 6.23 | 6.93 | 0.76x | – | 121 |
| `take_100000_clustered` | 4.68 | 5.64 | 5.69 | 6.25 | 1.33x | – | 6 |
| `take_10000_repeated` | 0.70 | 0.80 | 0.92 | 1.03 | 1.47x | – | 0 |

### 10M rows (medians in ms, 12 samples)

| Case | Rust (A) | Rust, decoded | Rust, our engine (B) | Elixir (C) | C/A | As Elixir lists (D) | C faults per call |
|---|---:|---:|---:|---:|---:|---:|---:|
| `full_scan` | 23.20 | – | 26.45 | 23.02 | 0.99x | – | 709 |
| `proj_2col` | 4.91 | – | 4.72 | 6.69 | 1.36x | – | 224 |
| `select_0_1pct` | 6.93 | – | 8.66 | 9.29 | 1.34x | 10.59 | 194 |
| `select_1pct` | 6.88 | – | 8.08 | 9.15 | 1.33x | 17.63 | 176 |
| `select_50pct` | 7.09 | – | 7.91 | 9.64 | 1.36x | – | 433 |
| `count_1pct` | 2.22 | – | 2.29 | 2.68 | 1.21x | – | 11 |
| `take_10` | 4.66 | 4.53 | 4.88 | 6.33 | 1.36x | 6.52 | 35 |
| `take_1000` | 24.21 | 27.47 | 28.57 | 29.02 | 1.20x | 34.55 | 707 |
| `take_100000` | 25.60 | 30.25 | 33.32 | 39.93 | 1.56x | 66.81 | 705 |
| `take_100000_shuffled` | 34.58 | 34.52 | 38.50 | 44.89 | 1.30x | – | 465 |
| `take_100000_dups` | 26.75 | 27.50 | 31.84 | 35.70 | 1.33x | – | 444 |
| `scan_limit_1000` | 3.20 | – | 3.27 | 4.31 | 1.35x | 4.55 | 2 |
| `take_100000_reverse` | 31.44 | 34.52 | 38.44 | 39.13 | 1.24x | – | 960 |
| `take_100000_clustered` | 27.37 | 29.29 | 32.51 | 34.51 | 1.26x | – | 888 |
| `take_10000_repeated` | 0.82 | 0.86 | 1.01 | 1.21 | 1.47x | – | 0 |

### Converting to Elixir lists

`to_list/2` on 200,000 values, median of 15 runs in fresh processes, in ns per value:

| Column | Before | Now |
|---|---:|---:|
| `u64` | 22 | 19 |
| `f64` | 40 | 34 |
| Distinct strings of about 10 bytes | 308 | 75 |
| Distinct strings of about 45 bytes | 301 | 117 |
| Distinct strings of about 195 bytes | 860 | 273 |
| 16 strings of about 55 bytes, repeated | 374 | 35 |

Strings are cut from blocks of up to 1 KiB instead of being allocated one by one, and repeated strings
share a term. A list of one million integers takes 20 ms, against 45 ms for `:lists.seq/2`, so
numbers are close to what the BEAM allows.

### 100M rows, 1.1 GB file (medians in ms, 8 samples)

One run of a reduced harness that skips the result digests, so this table checks row counts only.

| Case | Rust (A) | Elixir before | Elixir now |
|---|---:|---:|---:|
| `full_scan` | 360.6 | 497.4 | 315.0 |
| `proj_2col` | 46.4 | 216.5 | 61.2 |
| `select_1pct` | 51.7 | 226.6 | 70.6 |
| `count_1pct` | 16.5 | 18.4 | 16.9 |
| `take_10` | 5.6 | 10.3 | 6.5 |
| `take_1000` | 336.9 | 400.0 | 359.5 |
| `take_100000` | 314.4 | 457.2 | 351.0 |

What remains:

- Small calls cost 0.1–0.2 ms more than Rust in a warm process, and about 0.5–1 ms more in the tables,
  where the worker threads fall asleep between samples. A 5 ms pause doubled a 0.9 ms query.
- Decoding a list of 100,000 indices takes about 0.85 ms.
- Upstream returns a take as lazy filters over encoded chunks: a take of 100,000 rows from the 10M file keeps
  107 MB alive and costs another 19 ms on one thread when it is read. Layer B decodes the rows and keeps
  5.5 MB (10.9 MB before repeated strings stayed shared). "Rust, decoded" does the same decoding, without
  restoring the requested order or repeated rows, and is the closest comparison for B.
- Takes of 100,000 rows still cost several milliseconds more in C than in B on the 10M file, of which
  decoding the indices explains about 0.85 ms. The rest is not attributed.
- Resident memory after eight retained 10M-row scans were released: 187 MB within three seconds,
  520 MB without the background task.

## Execution Layers & Parity Contract

| Layer | Timed work |
|---|---|
| **A** | Minimal upstream Vortex (8 workers, like every layer, warm open handle, `with_concurrency(1)`, empty projection for `count`, semantically matched sort/dedup/inverse take) |
| **A_bounded** | Upstream scan stream routed through shared `engine::collect_bounded` (scan ablation) |
| **B** | Standalone Rust (`bench_abcd`) calling the exact production binding engine (`vortex_nif::engine`, `vortex_nif::selection`) used by C |
| **C** | Public Elixir API returning an opaque native `Vortex.Array` handle (or count integer) |
| **D** | Same public Elixir call plus `Array.to_columns/2` BEAM materialization (scoped to `<= 1M` rows for wide `proj_2col`/`select_50pct` scans) |

Every case verifies exact schema, row order, nullability, and every selected column across A, B, C (and D when enabled) via a canonical SHA-256 digest (`VTXDIGEST1`) outside timed loops. Intentional single-value corruption (`--case take_100000 --test-mismatch`) was executed on the final candidate and failed with `PARITY MISMATCH on take_100000 (C vs A)` as required.

## Previous Candidate Results at `d1f8269` (Medians in ms)

Measured 2026-12-21 at commit `d1f8269`. "Before" columns are the previous candidate (`134b1a0`), measured with 2 native workers; every layer now uses 8, the new default on this host. Layer A was also remeasured, so small differences include run-to-run noise of about 10–20%.

### 1M Rows (`abcd-final-1m-linux-x86_64.json`)

| Case | Rows | A | A_bounded | B | C | C before | D | D before | B/A | C/B | C/A thr |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `full_scan` | 1,000,000 | 3.28 | 3.52 | 3.6 | 6.87 | 7.24 | n/a | n/a | 1.096x | 1.912x | 47.7% |
| `proj_2col` | 1,000,000 | 0.9 | 1.0 | 1.05 | 2.92 | 2.94 | 149.3 | 481.45 | 1.164x | 2.782x | 30.9% |
| `select_0_1pct` | 1,000 | 1.58 | 1.67 | 1.97 | 3.94 | 3.93 | 3.98 | 6.11 | 1.246x | 2.002x | 40.1% |
| `select_1pct` | 10,000 | 1.53 | 1.57 | 1.8 | 3.57 | 4.5 | 5.1 | 14.62 | 1.183x | 1.98x | 42.7% |
| `select_50pct` | 500,000 | 1.65 | 1.79 | 1.71 | 3.62 | 3.82 | 76.84 | 515.81 | 1.04x | 2.114x | 45.5% |
| `count_1pct` | 10,000 | 0.84 | n/a | 0.84 | 1.04 | 0.96 | n/a | n/a | 1.007x | 1.231x | 80.7% |
| `take_10` | 10 | 2.64 | n/a | 2.83 | 6.29 | 6.53 | 6.13 | 6.95 | 1.072x | 2.226x | 41.9% |
| `take_1000` | 1,000 | 2.91 | n/a | 3.75 | 7.75 | 7.02 | 9.52 | 14.23 | 1.286x | 2.068x | 37.6% |
| `take_100000` | 100,000 | 4.3 | n/a | 5.43 | 12.3 | 13.92 | 86.38 | 306.26 | 1.262x | 2.266x | 35.0% |
| `take_100000_shuffled` | 100,000 | 14.12 | n/a | 11.93 | 20.84 | 20.15 | n/a | n/a | 0.845x | 1.747x | 67.8% |
| `take_100000_dups` | 100,000 | 6.44 | n/a | 6.21 | 14.86 | 12.88 | n/a | n/a | 0.965x | 2.391x | 43.3% |
| `scan_limit_1000` | 1,000 | 1.22 | 1.27 | 1.39 | 3.13 | 2.88 | 3.55 | 3.99 | 1.138x | 2.244x | 39.2% |
| `take_0` | 0 | 0.0 | n/a | 0.0 | 0.14 | 0.07 | 0.15 | 0.1 | x | x | 0.0% |
| `take_100000_reverse` | 100,000 | 8.4 | n/a | 6.14 | 15.14 | 13.71 | n/a | n/a | 0.731x | 2.465x | 55.5% |
| `take_100000_clustered` | 100,000 | 4.19 | n/a | 5.35 | 12.74 | 11.39 | n/a | n/a | 1.279x | 2.38x | 32.9% |
| `take_10000_repeated` | 10,000 | 0.74 | n/a | 0.83 | 2.37 | 1.82 | n/a | n/a | 1.125x | 2.856x | 31.1% |

### 10M Rows (`abcd-final-10m-linux-x86_64.json`)

| Case | Rows | A | A_bounded | B | C | C before | D | D before | B/A | C/B | C/A thr |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `full_scan` | 10,000,000 | 23.36 | 23.98 | 28.06 | 41.18 | 42.37 | n/a | n/a | 1.201x | 1.468x | 56.7% |
| `proj_2col` | 10,000,000 | 10.07 | 10.08 | 10.6 | 20.64 | 20.69 | n/a | n/a | 1.053x | 1.948x | 48.8% |
| `select_0_1pct` | 10,000 | 12.78 | 13.58 | 14.52 | 24.88 | 27.19 | 26.9 | 39.02 | 1.136x | 1.713x | 51.4% |
| `select_1pct` | 100,000 | 11.31 | 11.18 | 11.63 | 26.13 | 28.04 | 40.58 | 131.01 | 1.028x | 2.248x | 43.3% |
| `select_50pct` | 5,000,000 | 11.25 | 11.38 | 11.75 | 23.63 | 26.98 | n/a | n/a | 1.044x | 2.011x | 47.6% |
| `count_1pct` | 100,000 | 2.54 | n/a | 2.42 | 2.9 | 6.1 | n/a | n/a | 0.953x | 1.2x | 87.5% |
| `take_10` | 10 | 4.63 | n/a | 5.22 | 8.59 | 6.65 | 8.8 | 10.28 | 1.126x | 1.644x | 54.0% |
| `take_1000` | 1,000 | 24.35 | n/a | 28.93 | 49.29 | 48.89 | 48.91 | 67.43 | 1.188x | 1.704x | 49.4% |
| `take_100000` | 100,000 | 26.02 | n/a | 31.41 | 69.26 | 49.67 | 121.59 | 371.51 | 1.207x | 2.205x | 37.6% |
| `take_100000_shuffled` | 100,000 | 32.25 | n/a | 35.04 | 62.03 | 61.68 | n/a | n/a | 1.087x | 1.77x | 52.0% |
| `take_100000_dups` | 100,000 | 30.32 | n/a | 31.37 | 59.19 | 51.8 | n/a | n/a | 1.035x | 1.887x | 51.2% |
| `scan_limit_1000` | 1,000 | 2.1 | 2.1 | 2.43 | 4.51 | 4.05 | 4.66 | 4.83 | 1.154x | 1.857x | 46.7% |
| `take_0` | 0 | 0.0 | n/a | 0.0 | 0.09 | 0.07 | 0.1 | 0.09 | x | x | 0.0% |
| `take_100000_reverse` | 100,000 | 33.51 | n/a | 36.71 | 60.02 | 54.33 | n/a | n/a | 1.096x | 1.635x | 55.8% |
| `take_100000_clustered` | 100,000 | 25.53 | n/a | 28.6 | 55.36 | 53.54 | n/a | n/a | 1.12x | 1.936x | 46.1% |
| `take_10000_repeated` | 10,000 | 0.65 | n/a | 0.91 | 2.15 | 3.54 | n/a | n/a | 1.413x | 2.361x | 30.0% |

What changed since the previous candidate:

- **Materialization (D)** is 3 to 7 times faster on large results, because lists and rows are converted column by column.
- **Filtered counts** are about twice as fast on 10M rows.
- **Sparse takes from large files cost more in the binding**: `take_100000` on 10M rows takes 69 ms instead of 50 ms, while layer B is unchanged at about 31 ms. Results are now copied out of their source chunks so that they no longer keep those chunks in memory. The copies are parallel, but in the BEAM each new buffer also pays the page faults described below.

## M2 Bottleneck Attribution (`bench_m2_selection`)

Isolated old-vs-new logical-size check on the same gathered 1M-row arrays (5 trials, release build):

| Case | Selected / Unique | Old check | New columnar check | Speedup | Scalar probes (old -> new) | Temp bytes | Logical bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| `fixed_6col_sorted_100k` | 100,000 / 100,000 | 143.24 ms | 0.005 ms | **28,648.6×** | 100,000 -> 0 | 0 B | 3,800,000 B |
| `mixed_7col_sorted_100k` | 100,000 / 100,000 | 224.94 ms | 0.846 ms | **265.9×** | 100,000 -> 0 | 1,920 B | 9,237,500 B |
| `mixed_7col_reverse_100k` | 100,000 / 100,000 | 216.01 ms | 0.974 ms | **221.8×** | 100,000 -> 0 | 1,920 B | 9,237,500 B |
| `mixed_7col_dups_100k` | 100,000 / 1,000 | 2.99 ms | 0.098 ms | **30.5×** | 1,000 -> 0 | 1,920 B | 9,200,000 B |

End-to-end 1M `take_100000` dropped from **264.12 ms** (historical) / **265.83 ms** (M1 baseline) to **13.92 ms** (**19.0× speedup**, exceeding the 10× initial checkpoint) with full logical-budget safety preserved and verified across 14+ encodings (`cargo test --test selection_m2`, `test/contract/take_budget_test.exs`).

## M3 Fixed-Overhead Microbenchmarks & Residual Attribution

- Empty NIF (`active_jobs`): `0.0 us` median (`0 us` p95)
- Resource metadata (`array_info`): `5–8 us` median
- Plan compilation (`Scan.compile`): `8–11 us` median (proves a public prepare/cache API is unnecessary)
- Direct NIF + Tokio round-trip (no `Task.Supervisor`): `18 us` median
- Full `Request.call` round-trip (with `Task.Supervisor` safety): `45–47 us` median (`< 100 us` target; safety isolation retained)
- Cold open: Rust A `180–192 us` vs Elixir C `266–459 us`
- Materialization (Layer D vs C): BEAM term construction still dominates wide results (`proj_2col` 1M: `2.92 ms` native vs `149.30 ms` materialized; `take_100000` 1M: `12.30 ms` native vs `86.38 ms` materialized). `Array.to_buffer/2` avoids it for fixed-width columns.

### Disposition of Performance Objectives

| Objective | Observed on final candidate | Disposition |
|---|---|---|
| Async submission/response median `< 100 us` | `45–47 us` (`Request.call`) | **MET** |
| 10× speedup on 1M `take_100000` | `264.12 ms -> 12.3 ms` | **MET** |
| Binding efficiency `C >= 90%` of B (long native ops) | 10M: `take_10` 60.8%, `full_scan` 68.1%, `count_1pct` 83.3% | **MISS / RESIDUAL DOCUMENTED** |
| Large scan `C >= 80%` of A (aim 90%) | 10M: `full_scan` 56.7%, `count_1pct` 87.5%, `select_1pct` 43.3% | **PARTIAL / RESIDUAL DOCUMENTED** |
| Large selective reads aim `>= 85%` of A | 10M: `take_10` 54.0%, `take_100000` 37.6%, `select_0_1pct` 51.4% | **MISS / RESIDUAL DOCUMENTED** |

**Residual `C - B` explanation** (corrected 2026-12-21; the earlier allocator-contention explanation had not been measured and is wrong): the gap is page faults. The BEAM sets glibc's malloc trim threshold at startup, which turns off glibc's adaptive reuse of large buffers for the whole process. Every buffer over 128 KiB is returned to the OS when freed and faulted in again by the next request. Repeated full scans of a 4M-row, 63 MB file (60 iterations, 24-core x86-64 host):

| Host process | Median | Page faults per scan | Idle RSS afterwards |
|---|---:|---:|---:|
| Standalone Rust, layer B | 12.9 ms | ~15 | not measured |
| BEAM, default flags | 18.2–21.2 ms | 15,489 | 137 MB |
| BEAM, `+MYtt 1048576 +MYtp 65536`, `MALLOC_MMAP_THRESHOLD_=33554432` | 14.3 ms | 874 | 685 MB |

The number of worker threads does not explain the gap: with 2 or 8 threads in every layer, and with the native layers polled on workers like the binding, the binding stays about 2× layer B on 1M rows.

Link-time optimization was tested and not adopted: no case changed beyond noise, the library shrank by another 2.6 MB, and a clean build took over 8 minutes.

## Reproduction

```sh
MIX_ENV=prod mix compile --force --warnings-as-errors
sha256sum priv/native/vortex_nif.so native/vortex_nif/target/release/libvortex_nif.so
MIX_ENV=prod mix run --no-compile bench/abcd.exs --profile full --rows 1000000 \
  --output bench/results/abcd-final-1m-linux-x86_64.json --summary bench/results/ABCD_FINAL_1M.md
MIX_ENV=prod mix run --no-compile bench/abcd.exs --profile full --rows 10000000 \
  --output bench/results/abcd-final-10m-linux-x86_64.json --summary bench/results/ABCD_FINAL_10M.md
MIX_ENV=prod mix run --no-compile bench/abcd.exs --case take_100000 --test-mismatch
cargo run --release --offline --locked --manifest-path native/vortex_nif/Cargo.toml --example bench_m2_selection
```

## Writing compared with plain Rust

`bench/write.exs` writes the same decoded table (two integer columns, a timestamp, a nullable small integer, a float and a repeated string) from Elixir and with the upstream writer, taking turns, without syncing to disk. Both files had the same size and the same rows in every case. Median in ms, with the fastest sample in parentheses:

| Rows | Input | Rust | Elixir |
| --- | --- | --- | --- |
| 1,000,000 | One array | 81.8 (71.3) | 87.4 (80.7) |
| 1,000,000 | Batches of 65,536 rows | 85.9 (69.7) | 92.0 (84.2) |
| 10,000,000 | One array | 973.6 (769.8) | 917.4 (853.5) |
| 10,000,000 | Batches of 65,536 rows | 755.9 (669.2) | 844.6 (770.4) |

The 1M cases have 21 samples and the 10M cases 6, so differences of about 10% are within the noise. Starting from Elixir terms adds the conversion: a million rows took 612 ms from lists by column and 1,317 ms from maps by row, against 2,319 and 3,330 ms before tables too large for one native call were converted by column. Two fixed-width columns took 305 ms from lists and 63 ms from binaries with `from_buffer/3`.

A 65,536-row `:chunk_rows` gave no faster writes at 4 million rows (257 against 252 ms) and mixed effects on reads, so the default stays at the upstream value of 8,192. Raw data: [1M](write-1m-linux-x86_64.json), [10M](write-10m-linux-x86_64.json).
