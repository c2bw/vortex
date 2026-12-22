# Queries over datasets: time and memory

Compares 0.1.2 (`53f4f09`) with the changes of Milestone A in
[the tracking document](../../docs/development/qualification.md). Linux x86-64, 24 cores, 13 GB of
memory, Elixir 1.20.2, OTP 29, release builds. The machine was in use, so differences below 10%
mean little.

## The best rows of many files

    MIX_ENV=prod mix run --no-compile bench/top.exs --json out.json

Files of 2,000 rows with a random key and 200 bytes of text; `concurrency: 8`. Every row of the
table is a VM of its own. *Arrays* is the peak of `Vortex.Runtime.stats().array_bytes`, sampled
every millisecond, and *RSS* the growth of resident memory from an open dataset to its peak over
five runs. Both versions returned the same rows in all 16 cases. The raw data are
`top-0.1.2-linux-x86_64.json` and `top-linux-x86_64.json`.

| Files | N | ms, 0.1.2 | ms, now | Arrays MiB, 0.1.2 | Arrays MiB, now | RSS MiB, 0.1.2 | RSS MiB, now |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 2.6 | 1.2 | 0.00 | 0.00 | 2 | 2 |
| 1 | 10 | 3.3 | 1.6 | 0.01 | 0.00 | 6 | 4 |
| 1 | 100 | 5.3 | 1.9 | 0.09 | 0.02 | 8 | 6 |
| 1 | 1,000 | 9.0 | 3.5 | 0.45 | 0.43 | 29 | 21 |
| 10 | 1 | 4.3 | 3.6 | 0.01 | 0.00 | 17 | 11 |
| 10 | 10 | 4.6 | 3.1 | 0.11 | 0.01 | 19 | 13 |
| 10 | 100 | 18.8 | 4.3 | 1.09 | 0.19 | 26 | 35 |
| 10 | 1,000 | 19.4 | 7.2 | 12.79 | 2.20 | 73 | 95 |
| 100 | 1 | 39.2 | 16.2 | 0.12 | 0.00 | 11 | 9 |
| 100 | 10 | 59.1 | 19.1 | 1.24 | 0.02 | 16 | 12 |
| 100 | 100 | 54.8 | 24.7 | 13.16 | 0.24 | 62 | 24 |
| 100 | 1,000 | 106.3 | 30.1 | 108.36 | 2.43 | 157 | 99 |
| 1,000 | 1 | 350.5 | 187.8 | 1.31 | 0.00 | 58 | 61 |
| 1,000 | 10 | 380.7 | 202.1 | 14.40 | 0.02 | 72 | 51 |
| 1,000 | 100 | 353.3 | 239.6 | 126.94 | 0.24 | 199 | 52 |
| 1,000 | 1,000 | 1,785.3 | 474.7 | 1,481.00 | 2.21 | 1,242 | 135 |

0.1.2 held the best N rows of every file until the end. Now a running result takes them in the
order of the files, so what is held depends on N and the concurrency: 2.2 MiB for 1,000 rows
from 10, 100 or 1,000 files.

## Other queries

    MIX_ENV=prod mix run --no-compile bench/aggregate.exs --rows 1000000

One million rows in one file and in eight. The better median of two processes, each of nine runs.

| Source | Query | ms, 0.1.2 | ms, now | |
| --- | --- | ---: | ---: | ---: |
| file | sum of integers | 1.3 | 1.3 | +2% |
| file | sum of floats | 6.3 | 6.1 | -3% |
| file | sum, mean and deviation of floats | 27.0 | 28.8 | +7% |
| file | median and p99 | 40.5 | 42.8 | +6% |
| file | distinct integers | 69.8 | 73.4 | +5% |
| file | distinct texts | 375.5 | 360.4 | -4% |
| file | 100 groups, sum of floats | 17.3 | 18.9 | +9% |
| file | 100,000 groups, sum and mean | 51.8 | 56.2 | +8% |
| file | 100,000 groups, largest text | 88.3 | 82.2 | -7% |
| file | top 100 | 38.2 | 31.2 | -18% |
| file | top 100,000 | 1,292.9 | 400.7 | -69% |
| file | collect and sort | 266.4 | 261.1 | -2% |
| file | filter and count | 4.0 | 3.7 | -8% |
| dataset | sum of integers | 1.4 | 1.6 | +18% |
| dataset | sum of floats | 4.6 | 5.1 | +10% |
| dataset | sum, mean and deviation of floats | 8.2 | 10.3 | +26% |
| dataset | median and p99 | 26.7 | 27.7 | +4% |
| dataset | distinct integers | 90.4 | 96.5 | +7% |
| dataset | distinct texts | 539.0 | 496.8 | -8% |
| dataset | 100 groups, sum of floats | 7.1 | 7.7 | +9% |
| dataset | 100,000 groups, sum and mean | 73.5 | 76.1 | +4% |
| dataset | 100,000 groups, largest text | 107.4 | 97.5 | -9% |
| dataset | top 100 | 17.8 | 16.1 | -9% |
| dataset | top 100,000 | 753.7 | 355.4 | -53% |
| dataset | collect and sort | 376.9 | 366.8 | -3% |
| dataset | filter and count | 4.5 | 5.0 | +11% |

Queries below 15 ms were repeated in turns, 60 to 200 times in each of 4 to 8 processes. That left
about 9% for grouped sums, means and deviations of floats, the price of correcting for
rounding, and nothing else above the noise.

## Memory of groups

What `:max_bytes` counts against the growth of resident memory, one million rows of one file, one
VM each:

| State | Groups | Counted MiB | Peak RSS MiB | ms |
| --- | ---: | ---: | ---: | ---: |
| Keys, integers | 1,000,000 | 26.8 | 72.2 | 101 |
| Keys, texts of 25 bytes | 1,000,000 | 118.0 | 212.4 | 1,120 |
| `:sum` | 1,000,000 | 57.3 | 125.8 | 293 |
| `:mean`, `:stddev`, `:min`, `:count` | 1,000,000 | 103.0 | 189.7 | 377 |
| `:max` of texts | 1,000,000 | 65.8 | 177.1 | 365 |
| `:last` of texts | 1,000,000 | 126.8 | 244.2 | 3,418 |
| `:count_distinct`, integers | 1,000 | 26.8 | 81.4 | 105 |
| `:count_distinct`, integers | 1,000,000 | 61.1 | 172.2 | 197 |
| `:count_distinct`, texts | 1,000 | 73.5 | 98.3 | 768 |
| `:median` | 1,000 | 7.7 | 5.5 | 43 |
| `:median` | 1,000,000 | 57.3 | 143.7 | 322 |

The count is of what the state holds. The peak has the old and the new table while one grows, the
result, and the batch that was read, so it was 0.7 to 3.0 times the count.
