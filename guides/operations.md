# Operating Vortex

Arrays are immutable ERTS resources. They can be sent between processes in the same VM and retain their backing buffers. Use file bytes or IPC bytes for communication across nodes. Drain consumers and restart the VM when updating the native library.

The default request deadline is 30 seconds. The native runtime runs at most 16 requests at once; more requests wait in arrival order until their deadline and then return a typed busy error without having started. `Vortex.Runtime` documents `:worker_threads` and `:max_queued_jobs`; use `max_queued: 0` on a session, or `max_queued_jobs: 0` for the whole VM, to fail fast instead of waiting. A dataset opened with a session reads its files under that session's limits; with `max_queued: 0`, keep its `:concurrency` at or below the session's `max_active_jobs`, or some reads return `:busy`. A cursor has one owner and one read in flight. Its batch size is an upper row bound and its byte budget is an upstream estimate. Native buffers, upstream read-ahead and shared slices may contribute to RSS beyond the returned batch size.

Subscribe to open, scan, write and compute telemetry. Convert monotonic durations with `System.convert_time_unit(duration, :native, :microsecond)`. Local writes report bytes written and scans report returned rows and estimated buffer bytes. Remote clients expose cumulative requests and bytes fetched through `Vortex.Storage.stats/1`.

Published files get the mode of any new file (`0666` less the umask). Overwriting keeps the mode of the replaced file, and replaces a symbolic link rather than its target.

Keep local files immutable while readers hold them open. Enable `:overwrite` only when replacing a destination is intended. After `:commit_unknown`, verify the destination identity and data before retrying. Remote clients require valid conditional ranges and accept plaintext only when explicitly configured. Supply endpoints from deployment configuration.

Use the typed error code to diagnose failures. `:invalid_format` means the file did not open or decode under the pinned engine. `:resource_limit` means an operation exceeded its bounds. For large reads, reduce over a stream or change the applicable budget. Open separate BEAM instances for files from untrusted producers if isolation matters to the application.

A cursor decodes up to four row splits at once, or fewer when `:max_bytes` holds fewer
splits of the file, and retains them until they are read. Pass a smaller `:max_bytes` to
reduce this. Batches cut from a decoded split are returned without a native job, so they do
not count toward the active-job limits.

Remote reads of nearby segments are merged into requests of up to 1 MiB. A request reads at
most 64 KiB that no reader has asked for. One client sends up to 32 range requests at once.

The native library uses its own allocator, mimalloc, for the buffers it reads and decodes. The
BEAM's allocators and settings do not affect them, and `:erlang.memory/0` does not count them.
Freed buffers are kept for about a second so that the next request can reuse them, and mostly
return to the OS within some seconds after the last release. Threads that did a lot of small
work keep part of their free memory for later, which can add up to a few hundred megabytes on
a machine with many cores. It is reused, and in soak tests it did not follow the number of
requests. A 40-minute run left open a slow rise of at most about 35 MB per hour.

Two environment variables, set before the VM starts, trade speed for less memory. In a mixed
load, `MIMALLOC_PURGE_DELAY=10` (milliseconds) and `MIMALLOC_ALLOW_THP=0` each left about a
quarter less, while sorting took about 20% longer.

A native result stays in memory until the process that holds it is garbage-collected. A
process that keeps only small handles rarely collects by itself, so call
`:erlang.garbage_collect/0` between large results in a long-running loop, or run each one in
its own task.

A filtered `Vortex.stream!/2` over a dataset starts on up to three later files
early, and holds one batch of each. Otherwise cursor prefetch defaults to zero. A nonzero setting reserves capacity in a
bounded queue before pulling a batch. Up to 16 cursors can prefetch at once
and each can retain up to its configured number of future delivery batches.
A closed cursor drops its receiver and releases the worker's slot when its
pending native operation unwinds.

S3 writes stage the encoded file on local disk. By default, objects up to
64 MiB use a single PUT and larger objects use multipart upload. You can
lower `:multipart_threshold` to use multipart sooner. `:part_size` defaults
to 8 MiB and accepts 5 to 64 MiB. Each upload sends one part at a time and
supports up to 10,000 parts. `Vortex.Storage.write_stream/4` consumes
batches with the local writer's backpressure and begins publication after
writing the footer.

### Staging space, peak disk and peak RAM

Every S3 upload creates a private `.vortex-stage-*` directory inside `:staging_dir`
(configured on `Vortex.Storage.new/1` or per write; default: system temporary directory)
and deletes it automatically on completion, error, cancellation or owner exit.

- **Peak disk usage** equals the full encoded object size (`staged_bytes`) per concurrent
  upload. Pass `:max_staging_bytes` to enforce an explicit per-upload disk cap; exceeding
  it or hitting OS disk-full (`ENOSPC`) returns `:resource_limit` and removes the owned
  staging directory without affecting unrelated files.
- **Peak upload RAM** is bounded separately from disk: `upload_buffer_bytes` is at most
  `min(bytes, part_size)` for multipart uploads (one part buffer in memory at a time,
  5–64 MiB) or `bytes` for single-PUT uploads below `:multipart_threshold`.
- **Orphan cleanup**: if the OS process terminates abruptly (`SIGKILL`), call
  `Vortex.Storage.cleanup_staging/1` on the configured staging directory at startup. It
  removes only orphaned `.vortex-stage-*` entries that are not owned by an active upload
  in the current VM, leaving unrelated files untouched.

Successful remote writes return a `:write_id`. If publication becomes
ambiguous, pass the ID from the `:commit_unknown` error's details to
`Vortex.Storage.reconcile/4`. A matching current object returns
`{:ok, {:committed, byte_size}}`. An absent object or a different receipt
returns `{:ok, :unconfirmed}`. A concurrent overwrite or deletion can remove
evidence of an earlier successful write.

`Vortex.Storage.delete/3` removes one object. Deleting an absent object succeeds, so after
`:timeout` or `:io`, when the object may or may not be gone, call it again. Files that are open
on the object give `:source_changed` on their next read, so stop readers first or let them
handle it. With bucket versioning, open files keep working and the object remains as an older
version that still takes up space. Writing never deletes objects: remove those that a failed
write with `:partition_by` left behind yourself, from `details.remaining` of the error.

Interrupted multipart uploads trigger an abort for their known upload ID.
Inspect `:pending_multipart_uploads` and `:multipart_cleanup_failures` in
`Vortex.Storage.stats/1`. Configure a bucket lifecycle rule to expire
incomplete uploads, including uploads whose initiation response was lost
before the provider returned an upload ID.

## Budgets

Every eager operation accepts `:max_rows` and `:max_bytes` (defaults 1,000,000 rows
and 64 MiB). The byte budget measures a different quantity at each stage. Each stage
is enforced separately and a rejected call returns `:resource_limit` with no partial
value and no retained native job.

| Stage | Quantity measured by `:max_bytes` | Where enforced |
| --- | --- | --- |
| `Vortex.read/2`, `Vortex.collect/2` | Sum of upstream physical size estimates (`nbytes`) of retained chunks. A compressed or constant chunk counts its compressed size. Sparse filtered chunks are compacted before they are counted. | Native collector, after each chunk arrives |
| `Vortex.take/3`, `Vortex.Array.take/3` | Index working memory (24 bytes per requested position), physical estimate of the gathered unique rows, and the logical decoded size after duplicates are restored | Before index allocation, during the unique gather, and before restoring multiplicity |
| `to_list/2`, `to_rows/2`, `to_columns/2`, `at/2` | Approximate BEAM materialization: 32 bytes per term plus the payload of every binary | During term construction; aborted on the first overflow |
| Cursor batches | Physical estimate of each delivered batch | Native batch splitter |

Logical decoded size counts fixed-width values by their width and variable-width
values (strings, binaries, lists) by their decoded payload. Nulls count zero bytes.
A take result may physically share one value between many positions, so its physical
estimate stays small; the logical bound prevents later expansion from exceeding the
caller's budget. Native working memory for upstream decoding and BEAM materialization
are bounded independently by these stages, not by a single global figure.

## Deadlines and outcomes

Every request-style call accepts `:timeout` in milliseconds (1 to 3,600,000). The
native job starts its timer on submission and always sends exactly one terminal reply.
The caller waits until the deadline plus a 250 ms grace, then cancels and waits at most
one more grace period. A job cancelled that way returns `:timeout`. Whatever other terminal reply arrives is the single public outcome, so
a result that completed just before the deadline is returned rather than dropped. Only
BEAM monotonic time is used; native timers receive relative durations.

| Operation | Budget |
| --- | --- |
| `Vortex.read/2` on a path, bytes or object | One budget shared by open and collect |
| `Vortex.collect/2`, `Vortex.take/3`, `Vortex.count/2` | One budget per call |
| `Vortex.stream!/2` | `:timeout` per demand; optional `:total_timeout` bounds the whole enumeration from the first demand |
| `Writer.append/3` | Per call: accepted into the writer |
| `Writer.finish/2` | Footer, file sync, publication and directory sync |
| `Writer.write_stream/3` | `:timeout` applies to each append and to finish separately |

Options are validated before a cursor is allocated or an input enumerable is pulled.
A cursor whose `next/2` times out is cancelled, so the following call returns
`:cancelled` instead of silently skipping a row. Cancellation that arrives after a
result is computed but before delivery wins; cancellation after delivery is a no-op.
Owner death cancels the job and releases its admission permit.

After a writer timeout, `finish/2` reports a confirmed rollback
(`details.published == false`, staging removed), a confirmed publication (`{:ok, summary}`)
or an unknown outcome (`:commit_unknown`, `details.state == :publishing`); call
`finish/2` again to observe the final state. A failed parent directory sync after rename
returns `:commit_unknown` with `details: %{published: true, durable: :unknown}` and
never removes the output.
