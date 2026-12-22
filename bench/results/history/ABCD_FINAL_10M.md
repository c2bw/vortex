# Vortex Four-Layer (A/B/C/D) Benchmark Report

- **Source SHA**: `9804ec7dcb508ef0b21fcd730950196048799601` (diff: `440ae0c8b435`)
- **Loaded NIF**: `68168752` bytes, sha256 `e28f22c67da10fde...` (`MIX_ENV=prod`)
- **Lockfiles**: `mix.lock` `baa386476958`, `Cargo.lock` `b986a1095e40`
- **Host / Toolchain**: Intel(R) Xeon(R) Gold 5118 CPU @ 2.30GHz (24 schedulers, 8 native workers in every layer), Elixir 1.20.2 / OTP 29, rustc 1.97.1 (8bab26f4f 2026-07-14)
- **Dataset**: 10000000 rows, seed 20261220, 106546152 bytes, sha256 `d1e1ebbe737160f9...`, edition `core2026.08.3`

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
| `full_scan` | 10000000 | 23.2 | 26.21 | n/a | 26.45 | 23.02 | n/a | 1.14x | 0.87x | 100.8% | -3427.5 | 709 |
| `proj_2col` | 10000000 | 4.91 | 4.97 | n/a | 4.72 | 6.69 | n/a | 0.961x | 1.419x | 73.3% | 1978.0 | 224 |
| `select_0_1pct` | 10000 | 6.93 | 7.16 | n/a | 8.66 | 9.29 | 10.59 | 1.249x | 1.073x | 74.6% | 634.0 | 194 |
| `select_1pct` | 100000 | 6.88 | 6.91 | n/a | 8.08 | 9.15 | 17.63 | 1.174x | 1.132x | 75.2% | 1068.5 | 176 |
| `select_50pct` | 5000000 | 7.09 | 7.21 | n/a | 7.91 | 9.64 | n/a | 1.115x | 1.219x | 73.6% | 1731.5 | 433 |
| `count_1pct` | 100000 | 2.22 | n/a | n/a | 2.29 | 2.68 | n/a | 1.031x | 1.17x | 82.9% | 390.0 | 11 |
| `take_10` | 10 | 4.66 | n/a | 4.53 | 4.88 | 6.33 | 6.52 | 1.048x | 1.297x | 73.6% | 1447.5 | 35 |
| `take_1000` | 1000 | 24.21 | n/a | 27.47 | 28.57 | 29.02 | 34.55 | 1.18x | 1.016x | 83.4% | 456.5 | 707 |
| `take_100000` | 100000 | 25.6 | n/a | 30.25 | 33.32 | 39.93 | 66.81 | 1.301x | 1.199x | 64.1% | 6617.5 | 705 |
| `take_100000_shuffled` | 100000 | 34.58 | n/a | 34.52 | 38.5 | 44.89 | n/a | 1.114x | 1.166x | 77.0% | 6390.0 | 465 |
| `take_100000_dups` | 100000 | 26.75 | n/a | 27.5 | 31.84 | 35.7 | n/a | 1.19x | 1.121x | 74.9% | 3859.0 | 444 |
| `scan_limit_1000` | 1000 | 3.2 | 3.34 | n/a | 3.27 | 4.31 | 4.55 | 1.024x | 1.318x | 74.1% | 1040.0 | 2 |
| `take_0` | 0 | 0.0 | n/a | n/a | 0.0 | 0.07 | 0.1 | x | 75.0x | 0.0% | 74.0 | 0 |
| `take_100000_reverse` | 100000 | 31.44 | n/a | 34.52 | 38.44 | 39.13 | n/a | 1.223x | 1.018x | 80.4% | 684.0 | 960 |
| `take_100000_clustered` | 100000 | 27.37 | n/a | 29.29 | 32.51 | 34.51 | n/a | 1.188x | 1.061x | 79.3% | 1992.5 | 888 |
| `take_10000_repeated` | 10000 | 0.82 | n/a | 0.86 | 1.01 | 1.21 | n/a | 1.225x | 1.203x | 67.8% | 205.0 | 0 |

## Fixed-Overhead Microbenchmarks (medians in us)

| Operation | Median (us) | p95 (us) | Min (us) | Max (us) |
| --- | ---: | ---: | ---: | ---: |
| Rust cold open (A) | 185.0 |  | 163 | 1535 |
| Elixir cold open + close (C) | 417.5 |  | 347 | 698 |
| Empty/constant NIF (`active_jobs`) | 0.0 | 0 | 0 | 0 |
| Resource metadata (`array_info`) | 8.0 | 16 | 6 | 36 |
| Plan compilation (`Scan.compile`) | 10.0 | 17 | 10 | 30 |
| Direct NIF + Tokio round-trip (no Task.Supervisor) | 28.0 | 44 | 14 | 62 |
| Full `Request.call` round-trip (with Task.Supervisor) | 63.0 | 88 | 44 | 129 |
