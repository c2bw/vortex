# Qualification for 1.0

Tracks the work towards a stable release: what was checked, what was found, and what is still open.
Each result has one of these states:

- **PASS** - done, with the evidence named.
- **FAIL** - checked, and the target was missed.
- **UNVERIFIED** - could not be checked here.
- **DEFERRED** - left for later on purpose.
- **ACCEPTED LIMITATION** - only the maintainer gives this state.

The starting point is 0.1.2 (`53f4f09`). The native library is final at `46ed89a` (SHA-256
`50ca4c095184…`); results from `ef98616` hold for it too, since only the bound of sparse takes
differs. Everything here was done on one Linux x86-64 machine on 2026-12-22.

## Decision

**Ready for 0.1.3. Not yet ready for 1.0.** All work that can be done on this machine is done. Before
1.0 these are open:

1. **Real object storage.** Run the live suite with a disposable bucket on Amazon S3 and Cloudflare
   R2, or release 1.0 with writing and listing on S3 as a preview, as they are marked now.
2. **ARM64 Linux and macOS.** The changes since 0.1.2 ran only on x86-64. CI covers all
   five platforms weekly and for a release, before anything is published.
3. **Memory over the size of a file** misses its objective of 25%. The maintainer decides whether
   that is an accepted limitation. It is documented, stays below 0.6 GB in the study, and goes back.
4. **Late schedulers with 2 CPUs** and 16 tasks at once, 61 ms at p99. The same decision.


## Checks of the final revision

| Command | Result |
| --- | --- |
| `mix test --warnings-as-errors`, in three partitions | 342 passed |
| `mix test --only interop`, then `scripts/interop.sh` | 6 passed, both agree |
| `VORTEX_NATIVE_MODE=release mix test --only stress --seed 0` | 8 passed in 390 s |
| `cargo test --locked`, `cargo clippy --all-targets -- -D warnings` | 29 passed, no warning |
| `python scripts/r2_smoke.py --offline` | pass, on the emulator |
| `scripts/consumers.sh` | core, Explorer, Nx, Kino and Phoenix pass |
| `mix vortex.capabilities --check --release`, `scripts/api_manifest.exs --check`, `scripts/schema_fidelity.exs --check` | current |
| `cargo fmt --check`, `mix format --check-formatted`, `mix docs --warnings-as-errors` | pass |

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

## B. Reliability

| | Requirement | State | Evidence |
| --- | --- | --- | --- |
| B1 | Results name their build and machine | PASS | `provenance` in each file of [results](../../bench/results) |
| B2 | One hour of mixed work | PASS | [report](../../bench/results/RELIABILITY_REPORT.md) |
| B3 | Memory grows under 25% for ten times the rows | FAIL | 13 of 54 comparisons at `ef98616`; same report |
| B4 | Native memory goes back when idle | PASS | `scripts/memory_study.exs`, columns after 2, 10 and 60 s |
| B5 | Added p99 of the schedulers under 10 ms | PASS on 24 CPUs; with 2 CPUs FAIL for 16 tasks at once | same report |
| B6 | Resources end with their owner | PASS | `lifetime_test.exs`, `lifecycle_test.exs` |

## C. Storage and exchange

| | Requirement | State | Evidence |
| --- | --- | --- | --- |
| C1 | Keys are used exactly as given | PASS | `test/integration`, `s3_live.py`; [report](../../bench/results/PROVIDER_REPORT.md) |
| C2 | The live suite on an emulator and a self-hosted server | PASS | same report |
| C2 | Amazon S3 and Cloudflare R2 | UNVERIFIED | no bucket and credentials; `s3_live.py` and `r2_manual.yml` are ready |
| C3 | Exchange with Python, PyArrow and DuckDB | PASS | `mix test --only interop`; [report](../../bench/results/INTEROP_REPORT.md) |
| C4 | Capability matrix | PASS | `mix vortex.capabilities --check --release`, `docs_test.exs` |

## D. API and releases

| | Requirement | State | Evidence |
| --- | --- | --- | --- |
| D1 | Audit of the public API | PASS | each function has docs and a typespec; `scripts/api_manifest.exs --check` |
| D2 | Stable and experimental parts | PASS | [compatibility](../../guides/compatibility.md), [experimental](../../guides/experimental.md) |
| D3 | Errors, retries and recovery | PASS | [errors](../../guides/errors.md), `fault_test.exs` |
| D4 | Compatibility and deprecation | PASS | [compatibility](../../guides/compatibility.md) |
| D5 | Guides with tested examples | PASS | `docs_test.exs` runs the examples |
| D6 | Installation on Linux x86-64, glibc and musl | PASS | [report](../../bench/results/PLATFORM_REPORT.md) |
| D6 | Installation on ARM64 Linux and macOS | UNVERIFIED for this candidate | same report |

The audit of D1 led to no renamed or removed function. Functions that return a stream exist only
with `!`, because their errors come later. Closing, cancelling and inspecting exist only without it.

## E. Speed

| Requirement | State | Evidence |
| --- | --- | --- |
| Large native operations close to Rust | PASS on 10 million rows | [report](../../bench/results/PERFORMANCE_REPORT.md) |
| No unexplained regression above 10% | PASS | same report |

### More defects found and fixed

11. Listing failed when a key under the prefix had an empty part, and dropped the last `/` of keys
    that stand for folders.
12. Free native memory was in most cases not given back, and threads of the BEAM kept it for good:
    482 MB after sorting on 12 processes, now 22 MB.
13. Sparse takes from large files decoded dozens of chunks at once. A first bound of 16 made takes
    from 10 million rows 20% slower, which the comparison with 0.1.2 showed; with 32 they are as
    fast as before and hold 20 to 40% less memory.
14. The soak script ended at `:busy` from a cursor with read-ahead, which is a documented answer.

### More that was suspected and disproved

- Read-ahead places are not leaked: all were free in each rest of the soak.
- Memory does not grow over an hour. One of the soaks was flagged for it, but four runs together
  give -19 MiB per hour with a standard error of 14.
- Late schedulers with 2 CPUs and 16 tasks are not new: 0.1.2 is as late or later.
- Reads of a dataset did not become slower. A first comparison showed 12 to 23%, and six
  alternating rounds at most 8%.
- A fixed bound on takes does not raise the number of chunks on small machines: upstream uses the
  lower of both.

### More decisions

- Sums and means of floats stay corrected for rounding, for up to 10% more time.
- Nothing about the allocator of the BEAM changes, and no collection is forced in other processes.
- `Vortex.Storage` writing and listing stays a preview until a real provider was tested.
