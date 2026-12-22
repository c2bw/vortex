# Qualification for 1.0

Tracks the work towards a stable release: what was checked, what was found, and what is still open.
Each result has one of these states:

- **PASS** - done, with the evidence named.
- **FAIL** - checked, and the target was missed.
- **UNVERIFIED** - could not be checked here.
- **DEFERRED** - left for later on purpose.
- **ACCEPTED LIMITATION** - only the maintainer gives this state.

The starting point is 0.1.2 (`53f4f09`).

## A. Correctness and scale of queries

| | Requirement | State | Evidence |
| --- | --- | --- | --- |
| A1 | Top-N over datasets in bounded memory | PASS | `test/contract/top_test.exs`, `window_test.exs`; [report](../../bench/results/DATASET_REPORT.md) |
| A2 | One deadline for each call | PASS | `deadline_test.exs`, `lifecycle_test.exs`, `runtime_test.exs`; "Deadlines and outcomes" in the operations guide |
| A3 | Datasets and files agree | PASS | `differential_test.exs`, against a reference in plain Elixir |
| A4 | Decimals are exact | PASS | `decimal_test.exs` |
| A5 | Many groups | PASS | `cardinality_test.exs`, up to a million groups with `--only stress`; "Memory of groups" in the report |

### Defects found and fixed

1. `Vortex.top/4` over a dataset held the best rows of every file and sorted them all at the end.
2. Results of later files piled up without a limit behind a slow first file, in every dataset
   query, because `Task.async_stream/3` starts another task whenever one ends.
3. Merging, sorting and building results ignored the deadline: with 8 files of 200,000 rows,
   `top` with `timeout: 150` returned a result after 1,140 ms, and `group_by` with `timeout: 20`
   after 614 ms.
4. A stream restarted its timeout for each file that it went through without finding a row.
5. Arrow and Vortex IPC streams of a dataset opened its first file with 30 s, whatever `:timeout`.
6. A decimal sum over files could have 77 digits, where one file gives `:overflow`.
7. `Vortex.sum/3` and `Vortex.Array.sum/1` gave `:overflow` for `[max, 1, -5]`, whose total fits.
8. The sum of a column of only NaNs was `0.0` and not `nil` as documented.
9. `:max_bytes` counted values again in each file, and replaced texts forever, so that queries far
   below their limit gave `:resource_limit`.
10. `top` sorted all held rows again for every batch; 100,000 rows of a million took 1,293 ms, and
    now 401 ms.

### Suspected and disproved

- The decimal context of the calling process does not change sums. Totals are added as integers.
- `NaN`, infinities, signed zeros, non-ASCII text, days in zones with daylight saving, and all
  editions and compressions gave the same results in every division over files.

### Decisions

- Nothing spills to disk. A query that needs more than `:max_bytes` fails with `:resource_limit`.
- Merges and sorts check the deadline between their steps. One sort cannot be interrupted, so a
  query can end late by the time of one step.
- The memory of a dataset query is limited per state and by the concurrency, as the operations
  guide says, and not by one more option.
- `Vortex.sum/3` keeps the plain float sum of the engine, which is four times as fast.
  `Vortex.aggregate/3` corrects for rounding, at about 9% of the time of a grouped sum.
