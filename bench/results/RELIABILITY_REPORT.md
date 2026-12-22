# Reliability and memory

Current results, measured on 2026-12-22. The soak of record and the memory of takes are from the
native library built at `46ed89a` (SHA-256
`50ca4c095184a70a8435ef4f055edbb8065592d7b585384f1c910682458d356f`, release profile). The rest is
from `ef98616` (`09daeae2d6867187988f43503ec8d28e55d2ad221cecd37d87665e2646503453`), which differs
only in the bound of sparse takes. Machine:
Linux x86-64, 24-core Xeon Gold 5118, 13 GB RAM, Elixir 1.20.2, OTP 29, Rust 1.97.1. Other programs
of this machine were running and used swap. Results of 0.1.0 are in
[history](history/RELIABILITY_REPORT.md).

| | Requirement | State |
| --- | --- | --- |
| B2 | One hour of mixed work | PASS |
| B3 | Under 25% growth of memory for ten times the rows | FAIL: 13 of 54 comparisons meet it |
| B3 | Memory goes back after the work | PASS |
| B5 | Schedulers stay responsive, 24 CPUs | PASS |
| B5 | Schedulers stay responsive, 2 CPUs | PASS for each operation, over 10 ms with 16 tasks at once |
| B6 | Resources end with their owner | PASS |

## One hour of mixed work

`scripts/soak.exs` runs all operations at once from several processes for 3,660 s, 45 minutes with
the default session and 15 with two jobs at a time. It includes cancelled and expired requests,
killed owners, corrupt files and datasets that stop early. Every five minutes all workers rest for
30 s. A run passes with no mismatch, stale reply or resource left, a sample every 10 s, and no
sustained growth of memory.

| | Run of record | Second run | Third run |
| --- | ---: | ---: | ---: |
| Library | `46ed89a` | `ef98616` | `ef98616` |
| Status of the script | **pass** | unverified | unverified |
| Reason | | growth rule | a sample every 5 s |
| Outcomes | 1,774,232 | 2,059,016 | 1,874,881 |
| Mismatches, stale replies | 0, 0 | 0, 0 | 0, 0 |
| Jobs, files, arrays, cursors, writers left | 0 | 0 | 0 |
| Open descriptors before, after | 21, 21 | 21, 21 | 21, 21 |
| Threads before, after | 74, 72 | 74, 72 | 75, 72 |
| Resident memory before the work | 250 MiB | 258 MiB | 243 MiB |
| Highest during the work | 905 MiB | 911 MiB | 856 MiB |
| 8 s after the work | 407 MiB | 432 MiB | 415 MiB |

### Does memory grow?

The script flags growth when the median of the last three samples of a phase is 8 MiB above that of
three samples a third into it, and the slope is positive. Samples of this work vary by about 50 MiB,
so this rule can err in both directions: the run that passed had a higher slope than the one that
was flagged. This table therefore uses the mean of each five-minute cycle after the first ten
minutes of the normal phase:

| Run | Slope under work, MiB per hour | Slope at rest |
| --- | ---: | ---: |
| Of record | +33 (standard error 29) | +51 (90) |
| Second | +6 (35) | -76 (60) |
| Third | -43 (19) | +150 (85) |
| A first one, stopped after 2,130 s | -50 (41) | -285 (77) |
| Together, weighted | -19 (14) | |

The four runs show no growth. They cannot exclude a slow one: a run of several hours would.

The first run stopped because the script did not expect `:busy` from a cursor with read-ahead. The
library was right: cursors and filtered dataset streams share 16 places, and all were free again in
each rest. The script now handles it. That run does not count.

After the work, the process keeps about 160 MiB more than before it. About 1 MiB of it is held by
the BEAM; the rest is memory that the allocator keeps for reuse.

Data: [of record](soak-final-linux-x86_64.json), [second](soak-10s-linux-x86_64.json),
[third](soak-5s-linux-x86_64.json), [first](soak-crashed-linux-x86_64.jsonl).

## Memory over the size of the file

Each case runs in a VM of its own for 8 s after a warm-up on a small file, three times, two VMs at
once. While the study ran, the soak ran beside it for part of the time. Values are MiB of resident memory
over the baseline of the same VM (126 to 179 MiB), as medians of three runs. "Files" queries eight
files of this size, "short" reads 100 rows at a time, "take" 1,000 random rows. The column for
60 s comes from one run.

| Workload | Shape | 1M | 10M | 100M | 10M/1M | 100M/10M | Peak 100M | After 2 s | After 10 s | After 60 s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| full | fixed | 10 | 23 | 53 | +131% | +126% | 67 | 30 | 6 | 17 |
| full | variable | 16 | 59 | 80 | +274% | +36% | 93 | 43 | 3 | 10 |
| full | nested | 36 | 61 | 85 | +70% | +39% | 93 | 56 | 9 | 18 |
| projection | fixed | 3 | 9 | 30 | +263% | +219% | 36 | 32 | 6 | 2 |
| projection | variable | 3 | 8 | 29 | +194% | +278% | 36 | 28 | 7 | 14 |
| projection | nested | 2 | 7 | 27 | +256% | +279% | 29 | 28 | 7 | 7 |
| selective | fixed | 16 | 26 | 48 | +69% | +82% | 53 | 25 | 10 | 35 |
| selective | variable | 17 | 47 | 71 | +172% | +49% | 92 | 43 | 5 | 5 |
| selective | nested | 68 | 123 | 152 | +81% | +23% | 160 | 111 | 16 | 3 |
| stream_fast | fixed | 10 | 27 | 54 | +160% | +99% | 57 | 35 | 7 | 1 |
| stream_fast | variable | 16 | 58 | 75 | +267% | +29% | 88 | 42 | 5 | 10 |
| stream_fast | nested | 44 | 74 | 80 | +67% | +8% | 91 | 50 | 5 | 22 |
| stream_slow | fixed | 15 | 18 | 29 | +17% | +59% | 30 | 16 | 4 | -1 |
| stream_slow | variable | 16 | 31 | 46 | +91% | +50% | 53 | 29 | 6 | 11 |
| stream_slow | nested | 30 | 47 | 57 | +60% | +20% | 64 | 37 | 6 | 8 |
| take | fixed | 17 | 52 | 123 | +208% | +134% | 136 | 79 | 2 | 8 |
| take | variable | 25 | 130 | 380 | +410% | +193% | 405 | 299 | 1 | 1 |
| take | nested | 100 | 194 | 330 | +94% | +69% | 369 | 232 | 4 | 1 |
| group | fixed | 79 | 92 | 62 | +16% | -32% | 88 | 36 | 3 | 27 |
| group | variable | 80 | 72 | 60 | -10% | -16% | 70 | 34 | 3 | 22 |
| group | nested | 82 | 67 | 67 | -19% | +0% | 82 | 39 | 3 | 17 |
| files | fixed | 109 | 235 | 201 | +116% | -15% | 227 | 60 | 9 | 13 |
| files | variable | 192 | 338 | 342 | +76% | +1% | 388 | 152 | 6 | 19 |
| files | nested | 282 | 361 | 458 | +28% | +27% | 526 | 197 | 13 | -7 |
| short | fixed | 42 | 67 | 89 | +61% | +33% | 99 | 94 | 2 | 14 |
| short | variable | 68 | 85 | 137 | +25% | +62% | 156 | 138 | 7 | 9 |
| short | nested | 65 | 101 | 133 | +57% | +31% | 138 | 131 | 6 | 27 |

- **The objective of 25% is missed** in 41 of 54 comparisons. A hundred times the rows take 0.8 to
  15 times the memory.
- The highest median is 526 MiB, for eight nested files of 100 million rows. What grows is the index of the file,
  the chunks that a scan holds at once, and memory that the allocator keeps while work goes on.
- **It is given back.** Ten seconds after the work a median of at most 16 MiB remained in the 100M cases, and after a minute
  at most 35 MiB, which is within the noise of this machine.
- In all 243 runs the only native resources left were the file that the script holds open and its
  plan.

A random take decodes at most 32 parts of a file at a time, which holds 20 to 40% less memory than
0.1.2 in files from ten million rows on, at the same speed; [measurements](PERFORMANCE_REPORT.md#sparse-takes).
A limit on filtered scans made them about 20% slower for little memory, so it was not
applied. Data: [all but takes](memory-linux-x86_64.json) (its takes are from the older bound),
[takes](memory-take-linux-x86_64.json).

### Memory between tasks

Free native memory goes back to the system when no work has run for a moment. Before this change,
threads of the BEAM kept it:

| Work, then idle | 0.1.2 | Now |
| --- | ---: | ---: |
| Sorting on 12 processes | 482 MiB | 22 MiB |
| Serialising on 12 processes | 422 MiB | 19 MiB |

It costs 5 to 8% in repeated `Vortex.Array.to_columns/2`. No setting of the BEAM is changed.

## Schedulers

How late a process wakes up from a 1 ms timer while the library works, over at least 1,000
samples in each phase. The table shows the added p99 over an idle VM; the target is under 10 ms on hardware that is not saturated.

| Phase | 24 CPUs | 2 CPUs |
| --- | ---: | ---: |
| Each operation of the library alone | at most 0.73 ms | at most 3.8 ms |
| Building the terms of the test in Elixir, no library | 3.68 ms | at most 3.8 ms |
| 16 tasks at once | 0.51 ms | **61.5 ms** |
| Other programs on every CPU, no library | 272 ms | 271 ms |

With 2 CPUs and 16 tasks the added p99 is above 10 ms, on CPUs that are saturated. Five repeats
gave a p99 of 5 to 33 ms, against 34 to 62 ms with 0.1.2, so it is not a regression. The last row shows that an idle VM is later still when other programs use all CPUs,
without any work of this library. The longest single delays of operations alone were 24 ms
in `from_columns` on 24 CPUs, and 103 ms on 2 CPUs while memory was given back.

Data: [24 CPUs](scheduler-linux-x86_64.json), [2 CPUs](scheduler-2cpu-linux-x86_64.json).

## Lifetimes

`test/contract/lifetime_test.exs` covers owners that end, are killed or stop early, for files,
arrays, cursors, writers, plans and streams. The counters of `Vortex.Runtime.stats/0` return to
zero in each. An array lives until its last reference is collected, so a process that keeps one
and does not collect garbage also keeps its memory; the library does not force a collection.

## Reproduction

```sh
MIX_ENV=prod mix compile
MIX_ENV=prod mix run --no-compile scripts/soak.exs OUTPUT.json
MIX_ENV=prod VORTEX_STUDY_PARALLEL=2 mix run --no-compile scripts/memory_study.exs FIXTURES OUTPUT.json
MIX_ENV=prod mix run --no-compile scripts/scheduler_diag.exs OUTPUT.json
taskset -c 0,1 env ERL_FLAGS="+S 2:2 +SDcpu 2:2" MIX_ENV=prod \
  mix run --no-compile scripts/scheduler_diag.exs OUTPUT.json
```
