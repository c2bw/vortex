# Linux native memory under sustained load

The Linux default shares freed buffers across workers, keeps the one-second
mimalloc purge delay and skips transparent huge page requests for new arenas.
All three phases of the reproduction stayed below 120 MiB in every accepted
run. No median phase time increased. Timing ranges overlap, so the small
differences do not establish a general speedup.

## Shared cache

One caller can migrate between workers. A recently freed block can now be
reused on any worker without waiting for the original thread to process a
remote free. The cache has four size intervals per doubling, eight slots per
class and one 32 MiB budget for free blocks. Requests outside 32 KiB–2 MiB
or with alignment above 64 bytes stay on the original allocator. Class
rounding can add up to 25% to the size of a live request. The budget excludes
live blocks and allocator overhead. Idle collection drains the slots before
workers release their pages. The dirty scheduler cleanup path is unchanged.

This is a trade-off for other workloads. In the 12-caller allocator benchmark
median latency rose by 14% for grouping, 15% for top and 20% for sort.
Median throughput for these cases fell by 13%, 12% and 11% respectively.
Reads and filters improved in that benchmark. Test workloads that perform
many simultaneous large operations before deploying. A different size mix
can fill the cache with blocks that later requests cannot reuse until rest.

### Method

Linux x86-64, 24 logical CPUs, OTP 29, THP madvise, eight native workers.
Compared the source-built release at 0c8967a to the shared-cache build,
with no allocator overrides. Alternated the two shared objects three times,
checking SHA-256 before each run. Each run used a fresh VM and local disk.
The machine also hosted intermittent unrelated jobs. The final series waited
for quiet and retried samples if monitoring detected competing workloads,
including another active BEAM. Background services remained running.

For both builds, from the checkout root, with the same repro script:

```sh
export MIX_ENV=prod TMPDIR="$PWD/tmp"
mkdir -p "$TMPDIR"
VORTEX_BUILD_FROM_SOURCE=1 mix compile --force
mix run --no-compile memory_repro.exs
for n in 10000 1000000; do
  VORTEX_BENCH_ROWS=$n VORTEX_BENCH_RUNS=50 mix run --no-compile bench/local.exs
done
mix run --no-compile bench/allocator.exs --idle 2
```

Set `REPRO_LIMIT_MIB=120` on the candidate to enforce the target locally.
After eight seconds of rest, RssAnon was 99–109 MiB before and 79–84 MiB
after. Estimated native memory was 17–31 and −5 to 1 MiB respectively.
Some BEAM carrier pages are nonresident, so the subtraction can go negative.
The files and sorted group results for all 30 inputs matched the baseline
by SHA-256, with and without VORTEX_LOW_MEMORY=1.

Values are medians (minimum–maximum) across three runs. Scan and allocator
rows use per-run median latency. Positive time changes mean slower.

### Latency and peak memory

| Metric | 0c8967a | Shared cache | Change |
|---|---:|---:|---:|
| Write, ms | 591 (571–607) | 556 (552–582) | -5.9% |
| Write, MiB | 251 (237–269) | 62 (60–72) | -75.3% |
| Serial group, ms | 4965 (4931–5043) | 4879 (4743–5110) | -1.7% |
| Serial group, MiB | 261 (257–271) | 63 (61–73) | -75.9% |
| Concurrent group, ms | 3007 (2936–3343) | 2953 (2945–3004) | -1.8% |
| Concurrent group, MiB | 257 (254–264) | 82 (77–84) | -68.1% |
| Scan 10,000 rows, µs | 1016.50 (970.50–1017) | 1082.50 (1023–1095.50) | +6.5% |
| Scan 1,000,000 rows, µs | 3631 (3500–3914) | 3678.50 (3554–3807.50) | +1.3% |
| read × 1, ms | 0.52 (0.51–0.52) | 0.48 (0.43–0.53) | -7.8% |
| read × 12, ms | 0.85 (0.76–1.01) | 0.72 (0.71–0.82) | -15.8% |
| filter × 1, ms | 1.33 (1.18–1.41) | 1.16 (1.15–1.18) | -13.3% |
| filter × 12, ms | 1.71 (1.65–1.88) | 1.58 (1.47–1.66) | -7.3% |
| group × 1, ms | 22.96 (19.86–23.46) | 19.80 (19.64–20.26) | -13.8% |
| group × 12, ms | 33.37 (33.29–33.60) | 37.95 (37.06–39.71) | +13.7% |
| top × 1, ms | 9.85 (9.46–15.85) | 9.65 (8.47–10) | -2.1% |
| top × 12, ms | 18.68 (18.36–19.31) | 21.50 (19.75–22.19) | +15.1% |
| sort × 1, ms | 24.45 (24.35–24.99) | 24.95 (24.51–26.43) | +2.0% |
| sort × 12, ms | 61.49 (57.65–70.45) | 73.77 (72.88–74.32) | +20.0% |
| take × 1, ms | 0.95 (0.81–1.13) | 0.88 (0.87–0.94) | -6.7% |
| take × 12, ms | 3.37 (3.27–3.92) | 3.91 (3.78–4.03) | +15.8% |
| to_columns × 1, ms | 14.27 (14.08–14.32) | 13.81 (13.79–19.59) | -3.2% |
| to_columns × 12, ms | 97.26 (87.62–103.14) | 106.86 (104.81–107.47) | +9.9% |
| to_binary × 1, ms | 12.10 (11.72–12.44) | 11.27 (10.67–11.69) | -6.9% |
| to_binary × 12, ms | 39.98 (37.95–41.62) | 43.59 (38.75–45.75) | +9.0% |
| small × 1, ms | 6.68 (6.63–10.88) | 6.30 (6.25–6.93) | -5.7% |
| small × 12, ms | 49.96 (49.12–53.91) | 52.22 (47.57–53.06) | +4.5% |

### Read follow-up

With 200 samples per run instead of 50, again alternating three runs per
build, filtered scan latency was slightly higher at both sizes. The increase
in microseconds depends on the run. The separate allocator benchmark's
unfiltered reads were faster at both caller counts.

| Scan | 0c8967a, µs | Shared cache, µs | Change |
|---|---:|---:|---:|
| 10,000 rows | 988.5 (977.5–1017.5) | 1026.5 (1014–1051) | +3.8% |
| 1,000,000 rows | 3523 (3482.5–3776) | 3746 (3722.5–4285.5) | +6.3% |

### Other experiments

* Switching to mimalloc v2 alone left peaks around 188, 201 and 259 MiB
  in one exploratory run with a 100 ms delay. It also changes the option
  layout and the way idle cleanup works.
* An exact-layout cache with nonblocking mutexes and direct mimalloc
  reallocations still reached 194 MiB with eight callers in a trial.
* A prototype rounding to 64 KiB multiples with THP enabled still reached
  195 MiB in that phase. Using finer size classes reduces padding.
* The final design keeps eight workers and allows migration. It does not
  constrain parallel compression or require a change to the file format.

## Historical investigation before the shared cache

These measurements describe the earlier allocator in 0c8967a and its
predecessor. At that point the short purge delay and THP change were both
opt-in. That combination met the memory goal but missed the timing goal.
The shared-cache results above supersede the earlier recommendation.

### Attribution

A temporary Rust global allocator wrapper counted requested bytes allocated
minus freed, including reallocations, in separate thread counters. A sampler
summed them roughly every millisecond. At roughly 10 ms intervals the repro
also sampled Linux AnonHugePages from smaps_rollup. These diagnostic runs
are separate from timing. All figures below are MiB.

| Phase | Live requested median / max | Native peak | Live near peak | Huge pages near peak | Native peak with THP off |
|---|---:|---:|---:|---:|---:|
| Write | 6.0 / 21.8 | 282 | 11.0 | 246 | 219 |
| Serial group | 2.2 / 5.7 | 294 | 2.5 | 258 | 229 |
| Concurrent group | 13.5 / 18.5 | 280 | 15.5 | 178 | 231 |

Huge pages contain both used and unused memory. Disabling THP at startup
lowered these peaks by 49–65 MiB in a separate run. This estimates the
effect of THP, not the number of empty bytes inside huge pages. With THP off,
live maxima were 19.0, 5.7 and 18.4 MiB. Even allowing for the idle footprint,
most residency remained outside live allocations. Shortening arena reuse
reduced that remainder. The counters cannot split the remainder exactly
between free arena space, worker caches, fragmentation, allocator metadata
and unrelated VM memory. They miss transient allocations between samples
and allocations outside Rust's global allocator.

One caller issued writes serially, but eight threads each requested 77–128 MiB
cumulatively in allocations of at least 64 KiB across 30 writes. Serial
grouping also used multiple workers. The write peak of live bytes leaves
room for compression scratch space, but changing write batching alone could
save only a fraction of the resident plateau. No codec or parallelism changed.

Exploratory single runs gave write / serial / concurrent peaks of 242 / 242 /
227 MiB with an 80 ms purge delay, 169 / 160 / 161 with THP also disabled,
and 250 / 258 / 256 with a 64 MiB arena reserve alone. Setting a 20 ms delay
and turning off THP requests at NIF load still gave 193 / 174 / 154 because
Rustler had already allocated the first arena. The Linux constructor sets
defaults after mimalloc's OS initialization and before that arena. The VM's
THP_enabled flag remained 1. Explicit MIMALLOC_ALLOW_THP=0 gave 0.

### Timing protocol

Linux x86-64, 24 logical CPUs, OTP 29, THP madvise, eight native workers.
Release builds from source, fresh VMs, local disk, alternating original
and candidate shared objects with SHA-256 checks before runs. The runner
waited for low CPU use and logged background activity. Two final-build pairs
were discarded because a second BEAM workload overlapped their baselines.
Ordinary background services remained active.

```sh
export MIX_ENV=prod TMPDIR="$PWD/tmp"
mkdir -p "$TMPDIR"
VORTEX_BUILD_FROM_SOURCE=1 mix compile --force
# Unset for baseline. Use on the candidate build for the low-memory runs.
export VORTEX_LOW_MEMORY=1
mix run --no-compile memory_repro.exs
for n in 10000 1000000; do
  VORTEX_BENCH_ROWS=$n VORTEX_BENCH_RUNS=50 mix run --no-compile bench/local.exs
done
mix run --no-compile bench/allocator.exs --idle 2
```

Set REPRO_LIMIT_MIB to fail the repro above a local budget. We used 150
for regression headroom. RssAnon minus BEAM carrier sizes can be negative
at rest since some carrier pages are nonresident. Check RssAnon too.
The original script selected the highest RssAnon sample. The checked-in
version selects the highest estimated native sample and checks task exits.

### Results

Median (minimum–maximum) across three runs per build. Local scan times are
per-run medians over 50 samples. Allocator rows show operation and caller
count, using per-run median latency. Positive time changes mean slower.

#### Linux opt-in, updated repro

| Metric | Original | Low memory | Change |
|---|---:|---:|---:|
| Write, ms | 560 (555–593) | 714 (710–737) | +27.5% |
| Write, MiB | 273 (253–276) | 101 (87–102) | -63.0% |
| Serial group, ms | 4857 (4826–4998) | 5701 (5304–6585) | +17.4% |
| Serial group, MiB | 276 (258–285) | 99 (89–100) | -64.1% |
| Concurrent group, ms | 2971 (2854–2986) | 3455 (3432–3488) | +16.3% |
| Concurrent group, MiB | 276 (267–280) | 98 (98–104) | -64.5% |
| Scan 10,000 rows, µs | 940.50 (918.50–1032.50) | 987 (968–1047.50) | +4.9% |
| Scan 1,000,000 rows, µs | 3488.50 (3375.50–3734) | 3813 (3558.50–4128.50) | +9.3% |
| read × 1, ms | 0.47 (0.41–0.49) | 0.52 (0.46–0.65) | +10.7% |
| read × 12, ms | 0.76 (0.64–0.77) | 0.73 (0.67–0.85) | -4.3% |
| filter × 1, ms | 1.01 (0.99–1.18) | 1.19 (0.95–1.52) | +17.6% |
| filter × 12, ms | 1.53 (1.52–1.58) | 1.61 (1.53–1.76) | +5.6% |
| group × 1, ms | 19.58 (18.77–19.64) | 26.61 (26.14–27.45) | +35.9% |
| group × 12, ms | 38.15 (38.05–39.73) | 41.99 (40.77–42.52) | +10.0% |
| top × 1, ms | 9.20 (8.48–9.21) | 13.64 (10.88–13.83) | +48.3% |
| top × 12, ms | 18.39 (17.51–19.28) | 20.74 (19.71–21.68) | +12.8% |
| sort × 1, ms | 24.45 (23.54–24.68) | 30.82 (30.17–31.46) | +26.1% |
| sort × 12, ms | 72.47 (71.14–72.78) | 70.78 (70.29–89.57) | -2.3% |
| take × 1, ms | 0.91 (0.82–1.27) | 0.94 (0.91–1.35) | +3.3% |
| take × 12, ms | 4.49 (3.89–4.64) | 4.27 (4.26–4.71) | -5.0% |
| to_columns × 1, ms | 14.50 (14.07–14.79) | 22.38 (21.75–22.72) | +54.3% |
| to_columns × 12, ms | 110.83 (103.46–114.99) | 103.66 (98.44–125.55) | -6.5% |
| to_binary × 1, ms | 11.57 (11.53–12.02) | 14.54 (14–15.97) | +25.6% |
| to_binary × 12, ms | 45.79 (43.88–46.16) | 54.54 (47.18–57.12) | +19.1% |
| small × 1, ms | 6.53 (6.46–19.70) | 6.51 (6.23–10.48) | -0.3% |
| small × 12, ms | 46.46 (45.86–50.51) | 57.05 (53.39–58.78) | +22.8% |

#### Earlier prototype with the same policy always enabled, original repro

| Metric | Original | Low memory | Change |
|---|---:|---:|---:|
| Write, ms | 706 (697–730) | 703 (693–723) | -0.4% |
| Write, MiB | 234 (226–247) | 113 (94–117) | -51.7% |
| Serial group, ms | 4983 (4944–5105) | 5765 (5660–5992) | +15.7% |
| Serial group, MiB | 235 (228–248) | 108 (94–116) | -54.0% |
| Concurrent group, ms | 3028 (3008–3115) | 3534 (3520–3541) | +16.7% |
| Concurrent group, MiB | 237 (236–254) | 107 (92–110) | -54.9% |
| Scan 10,000 rows, µs | 1021.50 (961–1061) | 1013.50 (944–1029.50) | -0.8% |
| Scan 1,000,000 rows, µs | 3894 (3714–4102) | 3697.50 (3477.50–3825) | -5.0% |
| read × 1, ms | 0.45 (0.44–0.55) | 0.49 (0.43–0.56) | +8.8% |
| read × 12, ms | 0.75 (0.58–0.86) | 0.71 (0.60–0.77) | -5.7% |
| filter × 1, ms | 1.13 (0.95–1.24) | 1.01 (0.98–1.02) | -11.1% |
| filter × 12, ms | 1.58 (1.52–1.62) | 1.74 (1.63–1.76) | +9.7% |
| group × 1, ms | 20.37 (19.26–21.47) | 27.43 (26.17–28.69) | +34.7% |
| group × 12, ms | 39.56 (38.82–39.99) | 44.96 (43.35–45.05) | +13.7% |
| top × 1, ms | 9.28 (8.89–10.23) | 12.35 (11.95–12.53) | +33.1% |
| top × 12, ms | 19.20 (17.99–20.29) | 20.04 (19.88–21.73) | +4.4% |
| sort × 1, ms | 24.12 (23.41–24.14) | 30.68 (30.68–31.44) | +27.2% |
| sort × 12, ms | 73.19 (69.14–75.63) | 78.39 (73.41–79.69) | +7.1% |
| take × 1, ms | 0.86 (0.83–0.91) | 1.14 (0.94–1.28) | +32.8% |
| take × 12, ms | 4.41 (3.82–4.64) | 4.36 (4.26–4.44) | -1.1% |
| to_columns × 1, ms | 14.20 (14.15–14.67) | 21.09 (20.93–21.18) | +48.5% |
| to_columns × 12, ms | 105.47 (102.18–107.28) | 99.46 (97.42–112.44) | -5.7% |
| to_binary × 1, ms | 11.97 (11.72–12.58) | 15.49 (14.01–16.03) | +29.4% |
| to_binary × 12, ms | 44.83 (44.03–48.67) | 53.09 (51.32–54.44) | +18.4% |
| small × 1, ms | 8.44 (6.16–8.47) | 6.51 (6.49–6.88) | -23.0% |
| small × 12, ms | 47.90 (47.38–50.41) | 47.37 (46.18–54.17) | -1.1% |

After eight seconds of rest in the final comparison, RssAnon was 95–102 MiB
before and 79–81 MiB with the switch. Estimated native memory was 11–21
and −1 to 1 MiB respectively. The negative estimate illustrates the carrier
accounting limitation. The existing idle and dirty-scheduler cleanup paths
are unchanged.

In a separate parity check, each of 30 output files had the same SHA-256
across the original, final default and final low-memory build. Sorted group
rows serialized with term_to_binary also matched across all three.
