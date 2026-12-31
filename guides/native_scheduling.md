# Native scheduling audit

Every NIF in `native/vortex_nif` falls into one of three classes. The audit was
re-run against the source with
`rg -n -A2 '#\[rustler::nif' native/vortex_nif/src/*.rs native/vortex_nif/src/remote/*.rs`.

## Normal scheduler: submit and return

These NIFs validate small arguments, acquire an admission permit, spawn work on the
Tokio runtime and return a job reference. They do no I/O, decoding or list traversal
on the scheduler thread. The result arrives as one `{:vortex_reply, job, result}`
message.

| NIF | Work on the scheduler thread |
| --- | --- |
| `file_open_path`, `file_open_object`, `file_metadata`, `storage_list` | Path length and NUL check, spawn |
| `scan_collect`, `scan_count`, `scan_reduce`, `scan_group`, `scan_top`, `cursor_next`, `file_take_prepared` | Lease clone, owner/state check, spawn |
| `writer_append`, `writer_finish` | Owner check, spawn |
| `array_to_binary`, `storage_write`, `storage_publish_stage`, `storage_reconcile`, `storage_delete` | Owner/size check, spawn |
| `reference_submit` | Test-only reference fixture, spawn |

## Normal scheduler: constant-time state

| NIF | Bound |
| --- | --- |
| `job_cancel`, `active_jobs`, `prefetch_workers`, `runtime_stats`, `runtime_limits` | Atomic loads and one notify |
| `take_panics` | One mutex; at most a few recorded places |
| `cursor_ready` | Slices one decoded batch on a dirty CPU scheduler |
| `limiter_new`, `limiter_stats`, `limiter_acquire`, `permit_release` | Semaphore and counter updates; waiting happens on the async runtime |
| `cursor_stop`, `writer_state`, `storage_stats`, `storage_credentials` | One mutex held for a state transition; no I/O while held |
| `ipc_decoder_open` | Allocates an empty decoder |
| `top_shared` | Allocates an empty bound |
| `test_barrier_arm`, `test_barrier_release`, `test_barrier_reset` | Internal test hooks; one mutex, no allocation proportional to input |

## Dirty schedulers

| Class | NIFs | Reason |
| --- | --- | --- |
| DirtyCpu | `array_from_list`, `array_from_columns`, `array_from_rows`, `array_infer`, `array_infer_keys`, `array_infer_rows`, `array_from_buffer`, `array_from_text`, `array_buffer`, `arrow_values`, `array_values`, `array_columns`, `array_at`, `array_info` | Traverse caller lists or build output terms proportional to data; input capped at `MAX_INPUT_BYTES`, output capped by `:max_bytes` |
| DirtyCpu | `array_transform`, `array_compute`, `array_slice`, `array_take`, `array_filter`, `array_filter_by`, `array_in_order`, `array_search`, `array_sort`, `array_split`, `array_group`, `groups_merge`, `groups_finish`, `top_merge`, `top_finish`, `array_reduce`, `array_stats`, `array_tree` | Native compute or decoding; take decodes up to 1,000,000 indices |
| DirtyCpu | `selection_prepare`, `file_take`, `scan_compile`, `scan_dtype`, `cursor_open`, `file_open_buffer`, `file_info`, `file_close`, `storage_close`, `reference_ids` | Decode index lists or expressions, copy input bytes, or drop a file whose destructor may free footer state |
| DirtyCpu | `ipc_decoder_feed`, `ipc_decoder_finish`, `ipc_encoder_open`, `ipc_encoder_push`, `ipc_encoder_finish`, `ipc_file_decode`, `array_concat` | Arrow decode/encode proportional to input |
| DirtyIo | `folder_files` | Lists a folder and those below it |
| DirtyIo | `writer_open`, `writer_abort`, `ipc_file_write`, `storage_new`, `storage_stage`, `storage_stage_close`, `storage_cleanup_staging` | Create or remove files and directories, or build an HTTP client |

## Destructors

Resource destructors run on whichever thread releases the last reference, often a
normal scheduler during garbage collection.

- `Writer` drops of an unpublished staging file are moved to a blocking thread and
  counted in `Vortex.Runtime.stats().pending_cleanup`.
- `Array`, `File`, `Plan` and `Cursor` drops release reference counts and buffers
  without I/O.
- `Stage` (S3 multipart staging) removes its temporary directory when the last
  reference drops; the publish path closes it explicitly with `storage_stage_close`
  on a dirty I/O scheduler first.

## Evidence

The public file take decodes and normalizes its index list in `selection_prepare`.
The isolated reply task receives the native selection handle. It submits
`file_take_prepared` on a normal scheduler. The request keeps separate bounds for
index working memory and decoded output size after restoring duplicates.

The 300,000-row heartbeat regression covers fixture construction, conversion,
a 50,000-index take, and serialization. A second test measures individual phases.
In the recorded two-CPU investigation, release serialization p99 lateness fell
from 60.31 ms to 2.02 ms after moving writer policy initialization onto the
async runtime and sizing the Tokio worker pool to the available CPUs. The
diagnostic sampled at least 1,000 observations per measured phase.

The short CI test checks liveness with a 50 ms bound. Run
`scripts/scheduler_diag.exs` on an isolated runner for a quantitative comparison
to the idle heartbeat.
