# Vortex Four-Layer (A/B/C/D) Benchmark Report

- **Source SHA**: `46ed89a70f7b91ed713091fc73b852013256db25` (diff: `clean`)
- **Loaded NIF**: `69117296` bytes, sha256 `50ca4c095184a70a...` (`MIX_ENV=prod`)
- **Lockfiles**: `mix.lock` `baa386476958`, `Cargo.lock` `a7ea22d63a27`
- **Host / Toolchain**: Intel(R) Xeon(R) Gold 5118 CPU @ 2.30GHz (24 schedulers, 8 native workers in every layer), Elixir 1.20.2 / OTP 29, rustc 1.97.1 (8bab26f4f 2026-07-14)
- **Dataset**: 1000000 rows, seed 20261220, 10290704 bytes, sha256 `80dd602240f5a5e3...`, edition `core2026.08.3`

## Execution layers

- **A**: Minimal upstream Vortex with semantically matched queries/takes (warm open handle).
- **A_bounded**: Upstream scan stream + shared `engine::collect_bounded` ablation (default `max_splits_in_flight`).
- **A_decoded**: Upstream take that also decodes the selected rows on the workers. A returns lazy filters that keep whole chunks in memory; B and C return decoded rows when that saves memory.
- **B**: Standalone Rust calling the exact production binding engine (`engine::*`, `Selection`) used by C.
- **C**: Public Elixir API returning an opaque native `Vortex.Array` handle (or count integer).
- **D**: Same public Elixir call plus `Array.to_columns/2` BEAM materialization.

All results verified identical across A, B, and C using a full canonical SHA-256 digest (`VTXDIGEST1`) over schema, order, nullability, and every selected column.

## Query & Take Results (medians in ms)

| Case | Rows | A (ms) | A_bounded (ms) | A_decoded (ms) | B (ms) | C (ms) | D (ms) | B/A lat | C/B lat | C/A throughput | C−B (us) | C faults/call |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `full_scan` | 1000000 | 3.04 | 2.97 | n/a | 2.79 | 4.03 | n/a | 0.916x | 1.446x | 75.5% | 1243.5 | 22 |
| `proj_2col` | 1000000 | 1.23 | 1.26 | n/a | 1.22 | 1.25 | 60.11 | 0.988x | 1.026x | 98.6% | 31.5 | 0 |
| `select_0_1pct` | 1000 | 1.53 | 1.68 | n/a | 2.04 | 2.28 | 2.5 | 1.33x | 1.118x | 67.2% | 241.0 | 4 |
| `select_1pct` | 10000 | 1.55 | 1.55 | n/a | 1.74 | 1.96 | 2.95 | 1.127x | 1.123x | 79.0% | 214.0 | 23 |
| `select_50pct` | 500000 | 1.7 | 1.95 | n/a | 1.71 | 1.66 | 37.77 | 1.007x | 0.972x | 102.2% | -48.0 | 7 |
| `count_1pct` | 10000 | 0.74 | n/a | n/a | 0.76 | 1.27 | n/a | 1.031x | 1.673x | 57.9% | 511.5 | 0 |
| `take_10` | 10 | 2.71 | n/a | 2.8 | 2.93 | 3.09 | 3.57 | 1.081x | 1.055x | 87.7% | 160.0 | 18 |
| `take_1000` | 1000 | 2.98 | n/a | 2.99 | 3.39 | 3.53 | 4.25 | 1.137x | 1.04x | 84.6% | 134.5 | 5 |
| `take_100000` | 100000 | 4.43 | n/a | 5.12 | 5.76 | 6.7 | 35.48 | 1.301x | 1.163x | 66.1% | 937.0 | 9 |
| `take_100000_shuffled` | 100000 | 13.21 | n/a | 7.47 | 8.49 | 10.41 | n/a | 0.643x | 1.227x | 126.8% | 1923.5 | 6 |
| `take_100000_dups` | 100000 | 7.26 | n/a | 6.46 | 6.44 | 8.25 | n/a | 0.886x | 1.281x | 88.1% | 1809.0 | 0 |
| `scan_limit_1000` | 1000 | 1.61 | 1.49 | n/a | 1.52 | 1.82 | 1.72 | 0.945x | 1.196x | 88.4% | 299.5 | 0 |
| `take_0` | 0 | 0.0 | n/a | n/a | 0.0 | 0.08 | 0.1 | x | x | 0.0% | 76.5 | 0 |
| `take_100000_reverse` | 100000 | 9.06 | n/a | 6.08 | 6.92 | 8.15 | n/a | 0.764x | 1.178x | 111.1% | 1234.5 | 92 |
| `take_100000_clustered` | 100000 | 5.87 | n/a | 6.14 | 6.29 | 7.48 | n/a | 1.072x | 1.189x | 78.5% | 1190.5 | 108 |
| `take_10000_repeated` | 10000 | 0.67 | n/a | 0.77 | 0.81 | 1.35 | n/a | 1.207x | 1.672x | 49.5% | 542.0 | 3 |

## Fixed-Overhead Microbenchmarks (medians in us)

| Operation | Median (us) | p95 (us) | Min (us) | Max (us) |
| --- | ---: | ---: | ---: | ---: |
| Rust cold open (A) | 153.5 |  | 138 | 1213 |
| Elixir cold open + close (C) | 290.5 |  | 216 | 397 |
| Empty/constant NIF (`active_jobs`) | 0.0 | 0 | 0 | 0 |
| Resource metadata (`array_info`) | 5.0 | 11 | 4 | 23 |
| Plan compilation (`Scan.compile`) | 10.0 | 22 | 6 | 30 |
| Direct NIF + Tokio round-trip (no Task.Supervisor) | 23.0 | 36 | 12 | 46 |
| Full `Request.call` round-trip (with Task.Supervisor) | 63.0 | 91 | 44 | 184 |
