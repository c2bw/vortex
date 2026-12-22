# Vortex 0.1.0 Reliability Report (M0, N1, N2)

## Candidate & Provenance

- **Executable inputs SHA-256**: `fc5599fddffb628f99e5d3b7fd1c8a57e616ebd9b2cefe8d10631a5c62bdd042`
- **Release NIF (`priv/native/vortex_nif.so`)**: `ad37f7aa54612d12a2d4fb225667bd7f9161f60f35cf82b79eee9e5e4e98679f`
- **Host / Toolchain**: Linux x86-64, Intel Xeon Gold 5118 (24 cores), 13 GiB RAM, Elixir `1.20.2` / OTP `29.0.4`, Rust `1.97.1`

---

## M0 — Scheduler & CI Heartbeat Failure Analysis

### Root Causes Reproduced (5/5 under 2 CPUs)

Under `taskset -c 0,1 env ERL_FLAGS="+S 2:2 +SDcpu 2:2"`, the `b863b4c` baseline reproduced the CI failure (`p99 >= 50 ms`) in 5/5 runs:
1. `native/vortex_nif/src/request.rs` hardcoded `.worker_threads(2)`, saturating both cores during parallel BtrBlocks compression in `Array.to_binary/2` and starving BEAM normal schedulers (`227–273 ms` p99 debug; `60.31 ms` p99 release).
2. `array_to_binary` (`writer.rs`) and `storage_write` (`remote/multipart.rs`) constructed `VortexSession` synchronously on normal schedulers (`20–51 ms` per call in debug).

### Fixes Applied

- Sized Tokio workers from OS CPU affinity + Linux cgroup v2/v1 CPU quota: `(available_cpus - 1).clamp(1, 2)` workers and `available_cpus.clamp(4, 32)` blocking threads (`request.rs`).
- Cached per-edition `VortexSession` in `[OnceLock<VortexSession>; 7]` (`policy.rs`) and moved policy setup off normal schedulers into async Tokio tasks (`writer.rs`, `remote/multipart.rs`).
- Preserved original end-to-end test in `test/contract/runtime_test.exs`, added synchronized monitor-ready handshake and isolated phase checks (`idle`, `fixture_only`, `from_columns`, `to_columns`, `random_indices`, `array_take`, `to_binary`), and set `fail-fast: false` in `.github/workflows/check.yml`.

### Final Candidate Scheduler Evidence (`>= 1,000` samples/phase, seed `20261220`)

| Phase | 2-CPU Baseline Release p99 | Final 2-CPU Release p99 (max) | Final 24-CPU Release p99 (max) | Added p99 over idle (2-CPU) |
|---|---:|---:|---:|---:|
| `idle` | 1.12 ms | 1.11 ms (1.15 ms) | 1.13 ms (1.97 ms) | +0.00 ms |
| `fixture_only` | 1.44 ms | 1.60 ms (3.01 ms) | 1.37 ms (3.35 ms) | +0.49 ms |
| `from_columns` | 1.16 ms | 1.15 ms (23.37 ms) | 1.16 ms (29.34 ms) | +0.04 ms |
| `to_columns` | 1.11 ms | 1.11 ms (1.24 ms) | 1.10 ms (1.36 ms) | +0.00 ms |
| `random_indices` | 1.48 ms | 1.53 ms (10.36 ms) | 1.45 ms (1.96 ms) | +0.42 ms |
| `array_take` | 1.10 ms | 1.16 ms (86.96 ms) | 1.16 ms (94.73 ms) | +0.05 ms |
| `to_binary` | **60.31 ms** | 1.10 ms (1.81 ms) | 1.12 ms (1.71 ms) | -0.01 ms |
| `end_to_end` | 4.66 ms | 1.93 ms (3.47 ms) | 1.62 ms (7.10 ms) | +0.82 ms |

- Debug 2-CPU `test/contract/runtime_test.exs` (5/5 trials, `--seed 0`): all 10/10 tests passed in 5/5 trials (`p99 = 1 ms`, `max = 2–3 ms`, `800–1,006` samples).
- Release NIF `test/contract/runtime_test.exs` (`--seed 0`): 10/10 passed (`p99 = 2 ms`, `max = 4 ms`).
- Raw traces (with per-sample monotonic timestamps & GC pause traces):
  - Baseline: [`m0-baseline-2cpu-debug.json`](m0-baseline-2cpu-debug.json), [`m0-baseline-2cpu-release.json`](m0-baseline-2cpu-release.json)
  - Final candidate: [`scheduler-final-default-release-linux-x86_64.json`](scheduler-final-default-release-linux-x86_64.json), [`scheduler-final-2cpu-release-linux-x86_64.json`](scheduler-final-2cpu-release-linux-x86_64.json)
- `array_take` had one sample of 87–95 ms in each run (previously 46–51 ms); its cause is not known. p99 is unaffected.
- The heartbeat tests passed on Elixir 1.17 / OTP 27 in CI at `259f107`; CI has not run on this candidate.

---

## N1 — Sustained Streaming RSS Study (1M, 10M, 100M)

- **Raw artifact**: [`rss-plateau-final-linux-x86_64.json`](rss-plateau-final-linux-x86_64.json) (60 independent fresh-VM trials: 2 schemas × 2 sinks × 3 scales × 5 repeats × `>= 30 s` steady scans, `batch_size: 8192`, `prefetch: 0`, `chunk_rows: 8192`).
- **Historical comparison**: [`rss-plateau-linux-x86_64.json`](rss-plateau-linux-x86_64.json) had only 2 and 16 samples over 38 ms and 145 ms (`28,102,656` vs `44,687,360` incremental bytes, `+59%` incremental vs `+8.3%` total) and is recorded as `UNVERIFIED`.

### Results on the current candidate

Measured on 12 of 24 cores (6 native workers), while the soak ran on the other 12. The baseline now settles for 10 s first, so increments are not comparable with the previous run; total RSS is.

| Profile | Rows | Steady RSS | Previous steady RSS | Baseline | Increment | After drain | Growth over the smaller size |
|---|---:|---:|---:|---:|---:|---:|---|
| `fixed fast` | 1M | 135 MiB | 135.50 MiB | 130 MiB | 5.0 MiB | 134 MiB | — |
| `fixed fast` | 10M | 144 MiB | 142.52 MiB | 131 MiB | 13.9 MiB | 136 MiB | **FAIL** (+179% increment, +7% total) |
| `fixed fast` | 100M | 167 MiB | 153.95 MiB | 129 MiB | 38.2 MiB | 159 MiB | **FAIL** (+175% increment, +16% total) |
| `fixed slow` | 1M | 135 MiB | 134.54 MiB | 131 MiB | 3.8 MiB | 133 MiB | — |
| `fixed slow` | 10M | 143 MiB | 142.39 MiB | 132 MiB | 11.0 MiB | 136 MiB | **FAIL** (+189% increment, +6% total) |
| `fixed slow` | 100M | 154 MiB | 147.48 MiB | 132 MiB | 21.0 MiB | 144 MiB | **FAIL** (+91% increment, +8% total) |
| `nested fast` | 1M | 142 MiB | 144.49 MiB | 131 MiB | 10.5 MiB | 135 MiB | — |
| `nested fast` | 10M | 167 MiB | 159.53 MiB | 133 MiB | 33.2 MiB | 144 MiB | **FAIL** (+217% increment, +17% total) |
| `nested fast` | 100M | 237 MiB | 196.51 MiB | 132 MiB | 104.5 MiB | 222 MiB | **FAIL** (+215% increment, +42% total) |
| `nested slow` | 1M | 139 MiB | 141.38 MiB | 130 MiB | 9.3 MiB | 133 MiB | — |
| `nested slow` | 10M | 162 MiB | 159.25 MiB | 132 MiB | 28.9 MiB | 142 MiB | **FAIL** (+211% increment, +16% total) |
| `nested slow` | 100M | 190 MiB | 176.76 MiB | 132 MiB | 58.1 MiB | 164 MiB | **FAIL** (+101% increment, +17% total) |

All 60 trials released every native resource. **All eight size comparisons exceed the 25% limit on increment growth**, so the study's status is `fail`.

- **It is not proportional to the data streamed.** A two-minute follow-up streamed about 1.5 billion rows from a 10M-row nested file in 20 s with no upward trend: 172, 175, 165 and 172 MiB in successive quarters.
- **It grows with the size of the file**, as described below, and 100M nested rows with a fast reader now use about 40 MiB more than the previous candidate (237 against 197 MiB).
- **Workers and allocator arenas explain a part.** In the same follow-up, `worker_threads: 2` used about 160 MiB and `MALLOC_ARENA_MAX=2` about 163 MiB, against 172 MiB by default. These were single runs. The effect of read-ahead was not isolated.
- **Not proven:** that the 100M nested case levels off. Its RSS stayed within 224–255 MiB after the first 13 s of a 34 s trial, but a longer run was not made.

### Root-Cause Attribution (previous candidate)

1. **Zero resource leak**: All 60/60 trials drained with `active_jobs = 0`, `files = 0`, `arrays = 0`, `cursors = 0`, `open_fds <= baseline`, flat BEAM memory (`64.1–64.7 MiB` scan / `61.4–61.7 MiB` cooldown), flat `RssFile` (`13.2–13.3 MiB`), and live Elixir-owned `array_bytes <= 1.0 MiB` (one 8,192-row batch).
2. **Why `1M -> 10M` and `fixed 10M -> 100M` were `UNVERIFIED` (harness fix applied)**: In the 60-trial run, baseline was sampled at `t = 0..2 s` immediately after `mix run` startup + warmup, before ERTS/allocator startup carriers decayed by ~18 MiB around `t = 10 s` (`151 MiB -> 133 MiB`). Because the smaller increment was negative (`<= noise`), the strict formula correctly refused to divide by noise and marked those comparisons `UNVERIFIED`. `scripts/rss_plateau.exs` now runs full-VM GC and a `10 s` settle (`VORTEX_RSS_SETTLE_MS=10000`) after warmup before sampling baseline.
3. **Controlled isolation of `nested 1M / 10M / 100M` (settled baseline + `max_arr = 1` + glibc trim tunables)**:
   With warmup + 10 s settle, periodic per-stream GC (`max_arr = 1` verified throughout), and `GLIBC_TUNABLES="glibc.malloc.mmap_threshold=131072:glibc.malloc.trim_threshold=131072:glibc.malloc.arena_max=2"`:

   | Fixture (`max_arr = 1`) | Settled Base | After `open/1` | Scan Peak | End of Scan | After `close/1` + GC |
   |---|---:|---:|---:|---:|---:|
   | `nested 1M` (`chunk_rows: 8192` / `65536`) | 126.1 / 127.3 MiB | +0.55 / +0.57 MiB | +8.60 / +8.14 MiB | +8.60 / +5.14 MiB | +1.17 / +0.76 MiB |
   | `nested 10M` (`chunk_rows: 8192` / `65536`) | 125.0 / 126.3 MiB | +0.55 / +0.55 MiB | +27.60 / +23.88 MiB | +13.58 / +7.85 MiB | +2.82 / +1.96 MiB |
   | `nested 100M` (`chunk_rows: 8192` / `65536`) | 124.7 / 125.8 MiB | +0.71 / +0.45 MiB | +50.40 / +36.40 MiB | +30.00 / +17.99 MiB | +15.88 / +5.92 MiB |

   `Vortex.open/1` adds only `+0.45–0.71 MiB` across all scales. The `+53%` (`1M -> 10M`) and `+121%–129%` (`10M -> 100M`) growth occurs inside upstream Vortex `0.97.0` `scan()` (loading `O(N / chunk_rows)` split/layout/zone-map metadata plus glibc allocator retention), even with `max_arr = 1` and 8× larger chunks (`chunk_rows: 65536`). Total incremental RSS on an 821 MiB 100M-row file is `+18–36 MiB` (`< 1%` of uncompressed data) with zero leaks.

**Disposition**: Honest `FAIL` / `UNVERIFIED` under the strict `< 25%` per-decade incremental threshold — not fixable in this binding alone without modifying upstream Vortex `0.97.0` scan/layout metadata loading. Live streaming batch memory stays strictly bounded (`max_arr = 1`, `<= 1 MiB` live array bytes, 100% drain). Callers writing 100M+ row files should use larger `chunk_rows` (e.g., `65_536+`) to reduce scan metadata overhead.

---

## N2 — Full 1-Hour Two-Phase Soak & 10,000 Lifecycle Cycles

### Full 1-Hour Soak (`soak-final-linux-x86_64.json`)

- **Command**: `MIX_ENV=prod VORTEX_SOAK_SECONDS=3600 mix run --no-compile scripts/soak.exs bench/results/soak-final-linux-x86_64.json`
- **Candidate**: commit `d1f8269`, seed `20261220`, on 12 of 24 cores while the memory study ran on the others
- **Duration**: `3600.033 s` of work, sampled every `10 s` (271 normal + 91 constrained samples)
- **Outcome**: **`PASS`**: 13,067,045 total operations, `0` data mismatches, `0` stale replies, no VM crash:
  - `abort`: `1,590,425` | `busy`: `461,304` | `killed`: `1,573,141` | `halt`: `1,576,047` | `take`: `1,583,574` | `read`: `1,560,188` | `write`: `1,547,146` | `corrupt`: `1,600,037` | `retained`: `1,575,183`
- **Memory & Mailboxes**:
  - Baseline: `159.3 MiB` RSS, `22` FDs
  - Normal phase (`2,700 s`): median `155.9 MiB` (`149.4–160.3 MiB`), slope `+2.36 KB/s`, `sustained_rss_growth: false`, `max_mailbox: 6`
  - Constrained phase (`900 s`, `max_active_jobs: 2`, `max_queued: 2`): median `159.2 MiB` (`157.2–160.9 MiB`), slope `+2.15 KB/s`, `sustained_rss_growth: false`, `max_mailbox: 2`
  - After drain: `drained: true`, `161.4 MiB` RSS, `22` FDs, no live native resources

### 10,000 Lifecycle Cycles (`:stress`)

- **Command**: `VORTEX_NATIVE_MODE=release mix test --only stress --warnings-as-errors --seed 0`
- **Outcome**: **`PASS`** — `10,000` open/read/halt cycles completed in **`5,780 ms`** with `0` leaked native jobs on release NIF `ad37f7aa...`.

## Update: five-minute soak with the newer operations

`scripts/soak.exs` now also runs `top`, grouping with quantiles, distinct counts and a regex, filtered dataset streams (whole, stopped early, and with a killed owner), streams of rows into a file, and requests that hit their deadline. A 300 s run (229,396 outcomes, 6 workers) had no mismatch, stale reply or failure, and every native resource and file descriptor was released.

Its memory rose during the run, so the mix was repeated for three durations at the same time, with a sample after 5 s without work:

| Work | Outcomes | Peak RSS | RSS after 5 s idle |
| --- | ---: | ---: | ---: |
| 30 s | 12,394 | 693 MiB | 592 MiB |
| 90 s | 42,468 | 703 MiB | 524 MiB |
| 270 s | 182,573 | 745 MiB | 597 MiB |

Memory after the work does not follow the number of operations, so this shows no leak per operation. The allocator does keep most of the peak: about 530 MiB of native memory stayed with the process in this mix, while the BEAM held 64 MiB. These runs are too short to exclude slow growth over hours.

### 40-minute soak

`scripts/soak.exs` now passes a run from 30 minutes on, instead of an hour. A 2,400 s run (1,800 s normal, 600 s with `max_active_jobs: 2`) of the current code gave 1,941,179 outcomes: no mismatch, stale reply or failure, every operation completed, and all native resources and descriptors were released. It is still **unverified**, because the normal phase met the rule for sustained growth of memory: over its last 20 minutes, RSS rose about 10 KiB/s, or 12 MiB, while samples varied by about 50 MiB.

| Normal phase, quarter | 1 | 2 | 3 | 4 |
| --- | ---: | ---: | ---: | ---: |
| Median RSS | 703 MiB | 714 MiB | 716 MiB | 721 MiB |

RSS rose from 266 to about 720 MiB in the first four minutes and then stayed between 690 and 755 MiB. The constrained phase fell slightly (-13 KiB/s), and 8 s after the work RSS was 545 MiB, with the BEAM at 65 MiB. If the growth is real it is about 35 MiB per hour, which this run cannot tell from noise. A longer run would.

### Memory after the work

Most of what stays is free memory that mimalloc keeps for the thread that used it: the BEAM's dirty CPU schedulers and the helper threads of the native runtime. Unused helper threads now end after 2 s, and all free memory that can be reached goes back once nothing was freed for some seconds. In 16 s runs of this mix with about 14,000 outcomes this left 494 MiB instead of 520 and 573 MiB (one run after 8 s idle, against two after 5 s), so the gain is small. What the dirty schedulers keep can only be released from those threads.

Two settings of mimalloc keep less, but slow down common work, so the defaults stay. Users can set them as environment variables before the VM starts. Times are medians of 5 on a file of 5 million rows, each in two rounds:

| Setting | RSS after 8 s idle | Read | Group | Top | Sort | Write |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| default | 494 MiB | 25, 21 ms | 634, 603 ms | 157, 181 ms | 2.23, 2.28 s | 495, 523 ms |
| `MIMALLOC_ALLOW_THP=0` | 376 MiB | 15, 14 ms | 655, 773 ms | 189, 186 ms | 2.79, 2.68 s | 577, 528 ms |
| `MIMALLOC_PURGE_DELAY=10` | 361 MiB | 18, 18 ms | 699, 702 ms | 217, 236 ms | 2.66, 2.64 s | 607, 621 ms |
