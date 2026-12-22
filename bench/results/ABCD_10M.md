# Vortex Four-Layer (A/B/C/D) Benchmark Report

- **Source SHA**: `46ed89a70f7b91ed713091fc73b852013256db25` (diff: `clean`)
- **Loaded NIF**: `69117296` bytes, sha256 `50ca4c095184a70a...` (`MIX_ENV=prod`)
- **Lockfiles**: `mix.lock` `baa386476958`, `Cargo.lock` `a7ea22d63a27`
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
| `full_scan` | 10000000 | 32.85 | 33.1 | n/a | 36.29 | 27.61 | n/a | 1.105x | 0.761x | 119.0% | -8680.0 | 1529 |
| `proj_2col` | 10000000 | 5.86 | 6.18 | n/a | 6.37 | 6.15 | n/a | 1.087x | 0.965x | 95.4% | -223.5 | 121 |
| `select_0_1pct` | 10000 | 8.03 | 7.88 | n/a | 14.5 | 8.96 | 10.84 | 1.805x | 0.618x | 89.6% | -5538.0 | 87 |
| `select_1pct` | 100000 | 7.3 | 7.9 | n/a | 11.65 | 9.94 | 17.42 | 1.597x | 0.853x | 73.4% | -1711.0 | 17 |
| `select_50pct` | 5000000 | 7.58 | 7.93 | n/a | 8.23 | 9.26 | n/a | 1.085x | 1.125x | 81.9% | 1032.0 | 194 |
| `count_1pct` | 100000 | 2.42 | n/a | n/a | 2.34 | 2.56 | n/a | 0.967x | 1.098x | 94.2% | 229.0 | 2 |
| `take_10` | 10 | 6.52 | n/a | 6.05 | 6.59 | 5.9 | 5.52 | 1.01x | 0.895x | 110.6% | -694.0 | 39 |
| `take_1000` | 1000 | 32.26 | n/a | 35.86 | 34.3 | 27.61 | 31.75 | 1.063x | 0.805x | 116.8% | -6683.5 | 156 |
| `take_100000` | 100000 | 32.5 | n/a | 40.59 | 41.98 | 30.27 | 59.46 | 1.291x | 0.721x | 107.4% | -11707.0 | 149 |
| `take_100000_shuffled` | 100000 | 40.41 | n/a | 41.81 | 42.03 | 39.13 | n/a | 1.04x | 0.931x | 103.3% | -2904.0 | 496 |
| `take_100000_dups` | 100000 | 33.57 | n/a | 33.2 | 33.88 | 32.68 | n/a | 1.009x | 0.964x | 102.7% | -1206.0 | 237 |
| `scan_limit_1000` | 1000 | 3.85 | 3.93 | n/a | 3.98 | 3.84 | 4.27 | 1.033x | 0.964x | 100.4% | -144.0 | 74 |
| `take_0` | 0 | 0.0 | n/a | n/a | 0.0 | 0.09 | 0.1 | 1.0x | 87.0x | 1.1% | 86.0 | 0 |
| `take_100000_reverse` | 100000 | 35.69 | n/a | 37.4 | 38.6 | 41.32 | n/a | 1.082x | 1.071x | 86.4% | 2722.0 | 760 |
| `take_100000_clustered` | 100000 | 29.71 | n/a | 34.34 | 34.04 | 37.86 | n/a | 1.146x | 1.112x | 78.5% | 3814.5 | 151 |
| `take_10000_repeated` | 10000 | 0.81 | n/a | 0.94 | 1.14 | 1.46 | n/a | 1.41x | 1.282x | 55.3% | 321.5 | 0 |

## Fixed-Overhead Microbenchmarks (medians in us)

| Operation | Median (us) | p95 (us) | Min (us) | Max (us) |
| --- | ---: | ---: | ---: | ---: |
| Rust cold open (A) | 219.5 |  | 195 | 1628 |
| Elixir cold open + close (C) | 375.0 |  | 298 | 795 |
| Empty/constant NIF (`active_jobs`) | 0.0 | 0 | 0 | 3 |
| Resource metadata (`array_info`) | 5.0 | 10 | 4 | 52 |
| Plan compilation (`Scan.compile`) | 8.0 | 11 | 7 | 20 |
| Direct NIF + Tokio round-trip (no Task.Supervisor) | 20.0 | 28 | 7 | 101 |
| Full `Request.call` round-trip (with Task.Supervisor) | 51.0 | 68 | 40 | 84 |
