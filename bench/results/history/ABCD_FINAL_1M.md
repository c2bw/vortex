# Vortex Four-Layer (A/B/C/D) Benchmark Report

- **Source SHA**: `9804ec7dcb508ef0b21fcd730950196048799601` (diff: `clean`)
- **Loaded NIF**: `68168752` bytes, sha256 `e28f22c67da10fde...` (`MIX_ENV=prod`)
- **Lockfiles**: `mix.lock` `baa386476958`, `Cargo.lock` `b986a1095e40`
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
| `full_scan` | 1000000 | 3.05 | 2.71 | n/a | 2.72 | 3.09 | n/a | 0.892x | 1.138x | 98.6% | 375.0 | 50 |
| `proj_2col` | 1000000 | 0.67 | 0.68 | n/a | 0.68 | 1.02 | 63.5 | 1.013x | 1.503x | 65.7% | 342.0 | 14 |
| `select_0_1pct` | 1000 | 1.49 | 1.5 | n/a | 1.63 | 1.95 | 2.05 | 1.091x | 1.2x | 76.4% | 325.5 | 1 |
| `select_1pct` | 10000 | 1.32 | 1.37 | n/a | 1.45 | 1.71 | 2.38 | 1.1x | 1.18x | 77.0% | 261.0 | 9 |
| `select_50pct` | 500000 | 1.62 | 1.59 | n/a | 1.6 | 1.55 | 30.82 | 0.99x | 0.968x | 104.3% | -51.0 | 17 |
| `count_1pct` | 10000 | 0.67 | n/a | n/a | 0.69 | 0.99 | n/a | 1.034x | 1.43x | 67.6% | 298.5 | 0 |
| `take_10` | 10 | 2.31 | n/a | 2.61 | 2.77 | 3.29 | 3.85 | 1.199x | 1.188x | 70.2% | 520.5 | 23 |
| `take_1000` | 1000 | 2.55 | n/a | 2.94 | 3.26 | 3.49 | 4.73 | 1.279x | 1.068x | 73.2% | 222.0 | 7 |
| `take_100000` | 100000 | 4.24 | n/a | 5.38 | 5.33 | 6.93 | 34.65 | 1.257x | 1.298x | 61.2% | 1592.0 | 84 |
| `take_100000_shuffled` | 100000 | 12.45 | n/a | 8.0 | 8.47 | 11.0 | n/a | 0.681x | 1.298x | 113.2% | 2524.0 | 57 |
| `take_100000_dups` | 100000 | 6.45 | n/a | 4.86 | 6.44 | 8.37 | n/a | 0.999x | 1.3x | 77.0% | 1931.5 | 38 |
| `scan_limit_1000` | 1000 | 1.33 | 1.37 | n/a | 1.39 | 1.59 | 1.85 | 1.047x | 1.144x | 83.5% | 200.5 | 0 |
| `take_0` | 0 | 0.0 | n/a | n/a | 0.0 | 0.08 | 0.14 | 1.0x | 84.5x | 1.2% | 83.5 | 0 |
| `take_100000_reverse` | 100000 | 9.15 | n/a | 6.03 | 6.23 | 6.93 | n/a | 0.681x | 1.113x | 132.0% | 703.0 | 121 |
| `take_100000_clustered` | 100000 | 4.68 | n/a | 5.64 | 5.69 | 6.25 | n/a | 1.215x | 1.099x | 74.9% | 562.0 | 6 |
| `take_10000_repeated` | 10000 | 0.7 | n/a | 0.8 | 0.92 | 1.03 | n/a | 1.314x | 1.12x | 67.9% | 110.5 | 0 |

## Fixed-Overhead Microbenchmarks (medians in us)

| Operation | Median (us) | p95 (us) | Min (us) | Max (us) |
| --- | ---: | ---: | ---: | ---: |
| Rust cold open (A) | 174.5 |  | 157 | 909 |
| Elixir cold open + close (C) | 394.0 |  | 254 | 446 |
| Empty/constant NIF (`active_jobs`) | 0.0 | 0 | 0 | 3 |
| Resource metadata (`array_info`) | 5.0 | 9 | 4 | 27 |
| Plan compilation (`Scan.compile`) | 8.0 | 14 | 6 | 27 |
| Direct NIF + Tokio round-trip (no Task.Supervisor) | 26.0 | 43 | 8 | 167 |
| Full `Request.call` round-trip (with Task.Supervisor) | 76.0 | 95 | 63 | 114 |
