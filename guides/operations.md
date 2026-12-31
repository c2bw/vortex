# Operating Vortex

Arrays are immutable ERTS resources. They can be sent between processes in the same VM and retain their backing buffers. Use file bytes or IPC bytes for communication across nodes. Drain consumers and restart the VM when updating the native library.

The default request deadline is 30 seconds. The native runtime runs at most 16 requests at once; more requests wait in arrival order until their deadline and then return a typed busy error without having started. `Vortex.Runtime` documents `:worker_threads` and `:max_queued_jobs`; use `max_queued: 0` on a session, or `max_queued_jobs: 0` for the whole VM, to fail fast instead of waiting. Sorting a large table in memory takes its caller and up to one thread less than `:worker_threads`, and merging the groups of several files takes its caller and up to 7 threads. All callers share these helping threads, and work alone while none is free. A dataset opened with a session reads its files under that session's limits; with `max_queued: 0`, keep its `:concurrency` at or below the session's `max_active_jobs`, or some reads return `:busy`. A cursor has one owner and one read in flight. Its batch size is an upper row bound and its byte budget is an upstream estimate. Native buffers, upstream read-ahead and shared slices may contribute to RSS beyond the returned batch size.

Subscribe to open, scan, write and compute telemetry. Convert monotonic durations with `System.convert_time_unit(duration, :native, :microsecond)`. Local writes report bytes written and scans report returned rows and estimated buffer bytes. Remote clients expose cumulative requests and bytes fetched through `Vortex.Storage.stats/1`.

Published files get the mode of any new file (`0666` less the umask). Overwriting keeps the mode of the replaced file, and replaces a symbolic link rather than its target.

Keep local files immutable while readers hold them open. Enable `:overwrite` only when replacing a destination is intended. After `:commit_unknown`, verify the destination identity and data before retrying. Remote clients require valid conditional ranges and accept plaintext only when explicitly configured. Supply endpoints from deployment configuration.

Use the typed error code to diagnose failures. `:invalid_format` means the file did not open or decode under the pinned engine. `:resource_limit` means an operation exceeded its bounds. For large reads, reduce over a stream or change the applicable budget. Open separate BEAM instances for files from untrusted producers if isolation matters to the application.

A cursor starts with one row split and decodes more at once as its consumer goes on, up to
four. With a filter it goes up to two for each native worker, since few rows of each are left.
From a remote file it goes up to 32, as far as 32 MiB of them go, to hide the latency. A filter
without a limit and a remote file start with four. All of them are fewer when `:max_bytes` holds
fewer splits of the file, and they are retained until they are read. Pass a smaller `:max_bytes`
to reduce this. Batches cut from a decoded split are returned without a native job, so they do
not count toward the active-job limits. `Vortex.collect/2` and `Vortex.count/2` start with few
splits when a filter has a limit, and go on with as many as a full scan if those have few matches.

Remote reads of nearby segments are merged into requests of up to 1 MiB. A request reads at
most 64 KiB that no reader has asked for. One client sends up to 32 range requests at once.
Opening a file takes one request, for its last 64 KiB, or more if its footer is larger. It takes one or
two more on a server that does not support ranges that count from the end (`bytes=-65535`).

The native library uses its own allocator, mimalloc, for the buffers it reads and decodes. The
BEAM's allocators and settings do not affect them, and `:erlang.memory/0` does not count them.
What to expect of freed memory:

- By default mimalloc uses a one-second purge delay. Allocations prompt purges, and
  a background task also checks for free memory about every 1.5 seconds while releases
  continue. Threads give up their own cached pages after about five seconds without work.
  The delay controls when purging can run. It is not a deadline or a memory limit.
- A call that works for more than a millisecond on a dirty scheduler leaves nothing behind there.
  Shorter calls can leave some small pages on each scheduler that ran one.
- Memory in use elsewhere is not moved. A page goes back when its last block is free, so a few
  small results that live long can hold some of the pages they were made in.

One caller can use all native workers. On Linux, workers share a cache of freed
buffers so that a job can reuse memory even when it runs on another thread.
The cache holds up to **32 MiB across the NIF**. It accepts allocations from
32 KiB through 2 MiB with alignment up to 64 bytes, rounded up by at most 25%.
The cache drains when the workers give up their pages after rest. The limit
covers cached block sizes only. Active buffers, allocator overhead and memory
retained by mimalloc can raise RSS above it. `Vortex.Runtime.stats().array_bytes`
counts live array handles and misses temporary and cached buffers.

On Linux the NIF leaves the VM's transparent huge page (THP) policy alone and
by default skips huge page requests for new mimalloc arenas. The kernel can
still use huge pages under `always`. Set `MIMALLOC_ALLOW_THP=1` to restore
mimalloc's requests. Setting `MIMALLOC_ALLOW_THP=0` explicitly can disable THP
for the **whole VM** during mimalloc initialization.

Set `VORTEX_LOW_MEMORY=1` on Linux before VM startup to shorten mimalloc's
purge delay to 18 ms. This keeps the shared cache and can increase page faults
for allocations that miss it. Explicit mimalloc settings take precedence.
For example, `MIMALLOC_PURGE_DELAY=10` sets a 10 ms delay. Measure with your
own workload before changing these settings.

A native result stays in memory until the process that holds it is garbage-collected. A
process that keeps only small handles rarely collects by itself, so call
`:erlang.garbage_collect/0` between large results in a long-running loop, or run each one in
its own task.

A filtered `Vortex.stream!/2` over a dataset starts on up to three later files
early, and holds one batch of each. With a limit, it does so only once the first file
was not enough. Otherwise cursor prefetch defaults to zero. A nonzero setting reserves capacity in a
bounded queue before pulling a batch. Up to 16 cursors can prefetch at once
and each can retain up to its configured number of future delivery batches.
Files that datasets start early count as well. When all 16 places are taken, opening a cursor or
stream with `:prefetch` gives `:busy`, which is worth a retry, and datasets just start no file early.
A closed cursor drops its receiver and releases the worker's slot when its
pending native operation unwinds.

S3 writes stage the encoded file on local disk. By default, objects up to
64 MiB use a single PUT and larger objects use multipart upload. You can
lower `:multipart_threshold` to use multipart sooner. `:part_size` defaults
to 8 MiB and accepts 5 to 64 MiB, and an upload has up to 10,000 parts.
`:upload_concurrency` is the most parts of one upload that are sent at once,
1 to 16. It defaults to 4, or to as many parts as fit into 64 MiB if those are
fewer. `Vortex.Storage.write_stream/4` consumes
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
  `min(bytes, part_size * upload_concurrency)` for multipart uploads (by default at most
  64 MiB, and 32 MiB with the default part size) or `bytes` for single-PUT uploads below
  `:multipart_threshold`.
- **Partitioned writes** (`:partition_by`) upload up to 8 files at once, and files above
  `:multipart_threshold` one by one. Their upload RAM together is at most 64 MiB, or that of one
  upload if it takes more. All staged files are on disk before the first is uploaded. A write
  takes more than one job at a time only while a job is free and nobody waits, and never where
  `:max_queued` of its session or `:max_queued_jobs` is below 16. The jobs after the first count
  toward the limits of running jobs, but not toward those of waiting requests, so other requests
  may wait for them but are not turned away.
- **Slow connections**: uploads of one client that run at the same time slow each other down. The
  client's `:request_timeout` counts the time of each one only by its share, so an upload that
  fits alone also fits beside others. When the store hangs, they therefore fail only after
  `:request_timeout` times the number of uploads in flight, where each part counts as one, or
  after `:timeout` if that is earlier. With the defaults of 15 and 30 seconds, 8 hung files of a
  partitioned write take 2 minutes to fail, as each of them may take 8 times `:timeout`, and one
  hung upload in 4 parts takes 30 seconds. Lower `:request_timeout` to notice this sooner.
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

Queries that combine rows hold state instead of a result:

| Query | What `:max_bytes` limits | What memory grows with |
| --- | --- | --- |
| `Vortex.top/4` | The best rows and their keys, 64 MiB | `count`, not the number of rows or files |
| `Vortex.group_by/4` | The keys and all aggregates, 64 MiB; `:max_rows` limits the number of groups | The number of groups |
| `:count_distinct` | The same | The number of different values, per group |
| `:median`, `{:quantile, ...}` | The same | The number of values, 8 bytes each |
| `Vortex.aggregate/3` | The same, 256 MiB | Only what its distinct counts and quantiles hold |

The limit is on an estimate of what the state holds at the end of each step. Tables double in
size when they are full, and the result is built beside the state, so the memory of the process
rose in our measurements by up to three times the estimate for a moment. Nothing is written to
disk: a query that needs more than its limit ends with `:resource_limit` and frees everything.

Each file of a dataset is limited in the same way, and so is the merged state. A dataset reads
`:concurrency` files at a time and holds the results of at most twice as many, so its memory
stays below `(2 * concurrency + 1) * max_bytes`, usually by far. Lower the concurrency for
queries with large states. `Vortex.collect/2` holds the whole result in any case.

## Deadlines and outcomes

Every request-style call accepts `:timeout` in milliseconds (1 to 3,600,000). It sets one
deadline for the whole call. Each step gets the time that is left: waiting for a slot, opening
files, reading, merging the results of files, sorting, and building the result. No step starts
after the deadline.

| Operation | Budget |
| --- | --- |
| `Vortex.read/2` on a path, bytes or object | Opening and collecting |
| `Vortex.collect/2`, `Vortex.take/3`, `Vortex.count/2`, `sum`, `min`, `max` | The call, for a dataset with all its files |
| `Vortex.aggregate/3`, `Vortex.group_by/4`, `Vortex.top/4` | The call, with merging, `:order_by` and building the result |
| `Vortex.Dataset.open/2` | Listing, and reading the schemas of all files |
| `Vortex.stream!/2` | `:timeout` for each batch, from the demand to its delivery, however many files it goes through. The time the consumer takes does not count. Optional `:total_timeout` bounds the whole enumeration from the first demand |
| `Writer.append/3` | Per call: accepted into the writer |
| `Writer.finish/2` | Footer, file sync, publication and directory sync |
| `Vortex.write/3`, `Writer.write_stream/3` | `:timeout` applies to each append, to finishing and to an upload separately, since a producer may take any time. With `:partition_by`, up to 8 files are finished or sent at once and slow each other down, so each may take `:timeout` times the number of files that share it. An upload in parts is sent alone |
| `Vortex.Storage` calls | The call, with its retries and the pauses between them |
| `Vortex.Array` functions, conversions | None. They work on data in memory and run to their end |

Three moments are worth telling apart:

- **The deadline of the caller.** The native job starts its timer on submission and always sends
  exactly one terminal reply. The caller waits until the deadline plus a 250 ms grace, then
  cancels and waits at most one more grace period. Only BEAM monotonic time is used; native
  timers receive relative durations.
- **The end of the work.** Native code cannot be interrupted. It checks for the deadline and for
  cancellation at every read and between batches, and merges and sorts check between their
  steps, also within the sort of a large table. A single step or batch runs to its end, so a
  query over large batches can end a little after its deadline.
- **The release of memory.** Buffers go when the last step that uses them ends, which can be just
  after the call has returned `:timeout`. `Vortex.Runtime.stats/0` shows what is still there.

When a deadline, a cancellation and a result meet, the first of these applies: a cancellation
that arrives before the reply is delivered gives `:cancelled`; a passed deadline gives
`:timeout`; otherwise the result is returned, also when it completed just before the deadline
and arrives after it. Cancelling after delivery does nothing. A job that the caller had to
cancel because of its deadline returns `:timeout`. A request that never got a slot returns
`:busy` with `details.queued`, and has done nothing. A write that may have been published returns
`:commit_unknown`, never `:timeout`.

Options are validated before a cursor is allocated or an input enumerable is pulled.
A cursor whose `next/2` times out is cancelled, so the following call returns
`:cancelled` instead of silently skipping a row.
Owner death cancels the job and releases its admission permit.

After a writer timeout, `finish/2` reports a confirmed rollback
(`details.published == false`, staging removed), a confirmed publication (`{:ok, summary}`)
or an unknown outcome (`:commit_unknown`, `details.state == :publishing`); call
`finish/2` again to observe the final state. A failed parent directory sync after rename
returns `:commit_unknown` with `details: %{published: true, durable: :unknown}` and
never removes the output.
