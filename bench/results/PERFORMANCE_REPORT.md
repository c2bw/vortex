# Performance

Current results, measured on 2026-12-22. The tables against plain Rust are from the native library
built at `46ed89a` (release profile, SHA-256 `50ca4c095184a70a8435ef4f055edbb8065592d7b585384f1c910682458d356f`,
69,117,296 bytes). Those against 0.1.2 and for writing are from `ef98616`, which differs only in
the bound of sparse takes.
Machine: Linux x86-64, 24-core Xeon Gold 5118, 13 GB RAM, shared with other programs. Elixir
1.20.2, OTP 29, Rust 1.97.1, Vortex 0.97.0, Arrow 60.2.0. Results of 0.1.0 and how they came about
are in [history](history/PERFORMANCE_REPORT.md).

| Objective | State |
| --- | --- |
| Full scans close to Rust | PASS on 10M rows, 2% slower to 19% faster in two runs; on 1M rows 3.0 against 3.2 and 4.0 ms |
| Large operations at least 90% of our engine in Rust | PASS on 10M rows, with 89% as the lowest case above 5 ms; on 1M rows 78 to 98% for takes |
| No unexplained regression above 10% against 0.1.2 | PASS |
| Top rows of a dataset in bounded memory | PASS, see [datasets](DATASET_REPORT.md) |

## Compared with plain Rust

Medians in ms. "Rust" is a minimal program on the upstream library, "Rust, decoded" also decodes the
rows of a take, "our engine" is the Rust code of this library without the BEAM, and "Elixir" is the
public API with a native result. All use eight workers. Every case gives the same digest of schema,
order, nulls and values in all layers.

### One million rows

| Case | Rust | Rust, decoded | Rust, our engine | Elixir | As Elixir lists | Elixir of our engine |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `full_scan` | 3.04 |  | 2.79 | 4.03 |  | 69% |
| `proj_2col` | 1.23 |  | 1.22 | 1.25 | 60.11 | 98% |
| `select_0_1pct` | 1.53 |  | 2.04 | 2.28 | 2.5 | 89% |
| `select_1pct` | 1.55 |  | 1.74 | 1.96 | 2.95 | 89% |
| `select_50pct` | 1.7 |  | 1.71 | 1.66 | 37.77 | 103% |
| `count_1pct` | 0.74 |  | 0.76 | 1.27 |  | 60% |
| `take_10` | 2.71 | 2.8 | 2.93 | 3.09 | 3.57 | 95% |
| `take_1000` | 2.98 | 2.99 | 3.39 | 3.53 | 4.25 | 96% |
| `take_100000` | 4.43 | 5.12 | 5.76 | 6.7 | 35.48 | 86% |
| `take_100000_shuffled` | 13.21 | 7.47 | 8.49 | 10.41 |  | 82% |
| `take_100000_dups` | 7.26 | 6.46 | 6.44 | 8.25 |  | 78% |
| `scan_limit_1000` | 1.61 |  | 1.52 | 1.82 | 1.72 | 84% |
| `take_100000_reverse` | 9.06 | 6.08 | 6.92 | 8.15 |  | 85% |
| `take_100000_clustered` | 5.87 | 6.14 | 6.29 | 7.48 |  | 84% |
| `take_10000_repeated` | 0.67 | 0.77 | 0.81 | 1.35 |  | 60% |

### Ten million rows

| Case | Rust | Rust, decoded | Rust, our engine | Elixir | As Elixir lists | Elixir of our engine |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `full_scan` | 32.85 |  | 36.29 | 27.61 |  | 131% |
| `proj_2col` | 5.86 |  | 6.37 | 6.15 |  | 104% |
| `select_0_1pct` | 8.03 |  | 14.5 | 8.96 | 10.84 | 162% |
| `select_1pct` | 7.3 |  | 11.65 | 9.94 | 17.42 | 117% |
| `select_50pct` | 7.58 |  | 8.23 | 9.26 |  | 89% |
| `count_1pct` | 2.42 |  | 2.34 | 2.56 |  | 91% |
| `take_10` | 6.52 | 6.05 | 6.59 | 5.9 | 5.52 | 112% |
| `take_1000` | 32.26 | 35.86 | 34.3 | 27.61 | 31.75 | 124% |
| `take_100000` | 32.5 | 40.59 | 41.98 | 30.27 | 59.46 | 139% |
| `take_100000_shuffled` | 40.41 | 41.81 | 42.03 | 39.13 |  | 107% |
| `take_100000_dups` | 33.57 | 33.2 | 33.88 | 32.68 |  | 104% |
| `scan_limit_1000` | 3.85 |  | 3.98 | 3.84 | 4.27 | 104% |
| `take_100000_reverse` | 35.69 | 37.4 | 38.6 | 41.32 |  | 93% |
| `take_100000_clustered` | 29.71 | 34.34 | 34.04 | 37.86 |  | 90% |
| `take_10000_repeated` | 0.81 | 0.94 | 1.14 | 1.46 |  | 78% |

- Operations below about 3 ms carry a fixed 0.1 to 0.4 ms for the way through the BEAM.
- Single cases differ by 10 to 25% between runs on this machine, so ratios above 100% do not mean
  that Elixir is faster. An earlier run had `take_1000` on ten million rows at 82%, and three
  repeats at 96, 100 and 108%.
- Takes of 100,000 rows cost 0.9 to 1.9 ms more through Elixir on the smaller file. Decoding the
  list of row numbers takes about 0.85 ms of it.
- Raw data of the earlier run is in [history](history). Raw data of the tables: [1M](abcd-1m-linux-x86_64.json), [10M](abcd-10m-linux-x86_64.json), with p95 and all
  samples; [table for 1M](ABCD_1M.md), [table for 10M](ABCD_10M.md).

## Compared with 0.1.2

`bench/aggregate.exs`, two million rows of an integer, a float, two keys and a text, in one file and
in eight. Times in ms are medians of two alternating rounds with 20 samples in each. Memory is
the peak of resident memory during the samples over what was resident before.

| Source | Query | 0.1.2 | Now | Ratio | Now, p95 | Now, deviation | Now, memory |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| file | read everything | 10.8 | 10.3 | 0.95 | 11.1 | 0.3 | 0 MiB |
| file | read two columns | 4.1 | 3.9 | 0.94 | 4.2 | 0.2 | 0 MiB |
| file | read the 1% that match | 16.6 | 16.4 | 0.98 | 17.6 | 1.0 | 54 MiB |
| file | the same, as Elixir lists | 22.6 | 21.8 | 0.97 | 25.5 | 1.2 | 17 MiB |
| file | stream in batches | 24.0 | 21.3 | 0.89 | 23.3 | 0.6 | 0 MiB |
| file | to an Arrow stream | 137.1 | 137.6 | 1.00 | 149.5 | 3.8 | 10 MiB |
| file | sum of integers | 2.0 | 1.9 | 0.96 | 2.4 | 0.1 | 1 MiB |
| file | sum of floats | 10.3 | 10.5 | 1.02 | 11.5 | 0.4 | 16 MiB |
| file | sum, mean and deviation of floats | 49.4 | 51.4 | 1.04 | 56.0 | 1.9 | 0 MiB |
| file | median and p99 | 68.2 | 70.6 | 1.04 | 82.7 | 4.4 | 32 MiB |
| file | distinct integers | 133.9 | 127.0 | 0.95 | 141.9 | 4.9 | 17 MiB |
| file | distinct texts | 546.2 | 477.4 | 0.87 | 512.0 | 12.4 | 17 MiB |
| file | 100 groups, sum of floats | 31.6 | 34.0 | 1.08 | 37.9 | 1.3 | 4 MiB |
| file | 100,000 groups, sum and mean | 77.0 | 78.3 | 1.02 | 85.1 | 3.6 | 35 MiB |
| file | 100,000 groups, largest text | 122.1 | 122.5 | 1.00 | 140.6 | 4.8 | 58 MiB |
| file | top 100 | 62.9 | 57.2 | 0.91 | 70.1 | 2.7 | 14 MiB |
| file | top 100,000 | 2,243.9 | 618.1 | 0.28 | 657.0 | 11.4 | 31 MiB |
| file | collect and sort | 528.0 | 534.4 | 1.01 | 557.3 | 17.8 | 8 MiB |
| file | filter and count* | 5.7 | 5.7 | 1.00 | 7.0 | 0.3 | 52 MiB |
| dataset | read everything* | 8.8 | 8.9 | 1.01 | 9.5 | 0.2 | 10 MiB |
| dataset | read two columns* | 4.1 | 4.1 | 1.01 | 4.5 | 0.1 | 3 MiB |
| dataset | read the 1% that match* | 12.4 | 12.0 | 0.97 | 13.1 | 0.4 | 24 MiB |
| dataset | the same, as Elixir lists* | 18.2 | 16.8 | 0.92 | 19.1 | 0.6 | 27 MiB |
| dataset | stream in batches* | 32.5 | 31.2 | 0.96 | 35.7 | 1.3 | 0 MiB |
| dataset | to an Arrow stream* | 160.0 | 162.9 | 1.02 | 188.3 | 6.0 | 7 MiB |
| dataset | sum of integers* | 1.6 | 1.7 | 1.08 | 2.0 | 0.1 | 1 MiB |
| dataset | sum of floats* | 8.2 | 8.8 | 1.08 | 9.6 | 0.3 | 0 MiB |
| dataset | sum, mean and deviation of floats* | 14.9 | 15.9 | 1.07 | 18.2 | 1.6 | 1 MiB |
| dataset | median and p99* | 51.5 | 49.7 | 0.97 | 63.5 | 2.6 | 30 MiB |
| dataset | distinct integers | 176.1 | 175.5 | 1.00 | 207.4 | 10.2 | 65 MiB |
| dataset | distinct texts | 899.6 | 888.9 | 0.99 | 1,113.1 | 26.6 | 120 MiB |
| dataset | 100 groups, sum of floats | 13.2 | 14.5 | 1.09 | 15.7 | 0.9 | 0 MiB |
| dataset | 100,000 groups, sum and mean | 93.4 | 91.1 | 0.98 | 103.9 | 3.8 | 54 MiB |
| dataset | 100,000 groups, largest text | 109.2 | 106.6 | 0.98 | 120.7 | 4.5 | 20 MiB |
| dataset | top 100 | 27.9 | 28.6 | 1.03 | 33.1 | 1.6 | 11 MiB |
| dataset | top 100,000 | 1,016.3 | 462.3 | 0.45 | 516.9 | 15.0 | 14 MiB |
| dataset | collect and sort | 628.1 | 625.7 | 1.00 | 696.6 | 15.3 | 13 MiB |
| dataset | filter and count* | 7.4 | 7.6 | 1.03 | 8.3 | 0.3 | 1 MiB |

\* In the two rounds, some queries over a dataset were 12 to 23% slower, and `filter and count` 30%. These cases were
run again in six alternating rounds of 30 or 40 samples, shown here, and most also in five rounds after
heavy sorting. The slowdown did not come back, so other programs of the machine are the likely cause. The
largest ratio in the rounds after sorting was 1.11, for the sum of integers over a dataset: 1.7 and 1.9 ms.

- **Slower on purpose**: sums, means and deviations of floats are corrected for rounding, and take up
  to 10% longer. The same build without the later changes is equally slow.
- **Faster**: `top` with many rows, 3.6 times in a file and 2.2 times in a dataset.
- `Vortex.Array.to_columns/2` in a loop is 5 to 8% slower, because memory is given back.

Raw data of all rounds: [compare-0.1.2-linux-x86_64.json](compare-0.1.2-linux-x86_64.json).

### Sparse takes

1,000 random rows, medians of four alternating rounds. Memory is the peak over what was resident.

| File | 0.1.2 | Now |
| --- | ---: | ---: |
| 1M rows, fixed-width columns | 2.0 ms, 21 MiB | 1.7 ms, 20 MiB |
| 1M rows, with texts | 5.0 ms, 11 MiB | 5.4 ms, 13 MiB |
| 10M rows, fixed-width columns | 12.3 ms, 88 MiB | 10.6 ms, 52 MiB |
| 10M rows, with texts | 32.3 ms, 175 MiB | 30.3 ms, 110 MiB |
| 100M rows, fixed-width columns | 103 ms, 152 MiB | 86 ms, 123 MiB |
| 100M rows, with texts | 180 ms, 507 MiB | 162 ms, 334 MiB |

At most 32 parts of a file are decoded at a time. A bound of 16 held less, but was 20% slower on
10M rows. Upstream uses four for each CPU, so nothing changes with 8 CPUs or fewer.

## Writing

One million rows of six columns, without syncing to disk, medians of 9 samples in ms:

| Input | Rust | Elixir |
| --- | ---: | ---: |
| One array | 81.2 | 85.7 |
| Batches of 65,536 rows | 84.1 | 87.9 |
| Lists by column | | 620 |
| Maps by row | | 1,224 |

0.1.2 took 88.2 and 93.6 ms for the first two. The files of both writers have the same size.

## Reproduction

```sh
MIX_ENV=prod mix compile
MIX_ENV=prod mix run --no-compile bench/abcd.exs --profile full --rows 10000000 \
  --output OUTPUT.json --summary OUTPUT.md
MIX_ENV=prod mix run --no-compile bench/aggregate.exs --json OUTPUT.json
MIX_ENV=prod mix run --no-compile bench/write.exs
```

To compare versions, build each in its own clone and run them in turns with the same
`VORTEX_BENCH_DIR`.
