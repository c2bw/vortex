# Memory and Runtime Metrics Reference

## Memory model

Vortex keeps columnar buffers in Rust native memory, exposed to Elixir as immutable ERTS resource references (`Vortex.File`, `Vortex.Array`, `Vortex.Cursor`, `Vortex.Writer`, `Vortex.Storage`).

- **BEAM heap** holds only small handle structs until you explicitly call `Vortex.Array.to_list/2`, `to_columns/2`, `to_rows/2`, `at/2`, or `Vortex.Nx.to_tensor/2`.
- **Native RSS** holds active Vortex buffers, decompressed scan chunks, per-client HTTP/S3 range caches (`:cache_bytes`), and allocator arenas.
- **Slice retention**: `Vortex.Array.slice/3` and `Vortex.Array.child/2` are zero-copy views that retain their backing native buffers until the last slice or child is garbage-collected. Call `Vortex.Array.compact/1` when keeping a tiny slice of a large array long-term: it copies the visible values, including nested columns, into new buffers.
- **Sparse results**: `Vortex.take/3`, `Vortex.Array.take/3` and filtered scans compact a result automatically when its rows need less than half of the memory they would otherwise keep alive. Other results keep their encodings.
- **Direct column extraction**: `Vortex.Array.to_columns/2` encodes selected children directly into column lists without materializing an intermediate list of row maps. Prefer it over `to_rows/2` for wide tables.
- **Strings on the BEAM heap**: equal strings that are close together in a column usually share one term. A string longer than 64 bytes may be part of a block of up to 1 KiB, which it keeps alive; use `:binary.copy/1` before storing a few of many such strings for long.
- **Timestamps on the BEAM heap**: a `DateTime` takes about 21 words. One that is far from those before it in its column takes about 35, since it does not share the names of its fields. For many of them, `structs: false` gives integers instead.
- **Open files**: an open file keeps the dictionaries and zone maps that queries on it have read, so later queries do not read and decode them again. All open files of the VM together keep up to 64 MiB, and one file up to 16 MiB; beyond that, those of the file that was not queried for the longest time go first. These sizes are estimates from the bytes read, three times as much for files with text, as its size after decoding is not known; `Vortex.Runtime.stats().reader_bytes` has the current sum. They are also dropped when a read fails, when the file is closed, and when its object is deleted or overwritten through the same storage client. After an overwrite, an open file can still answer from the ranges in the cache of the client (`:cache_bytes`), so not every query notices it. A deletion also removes those ranges. Files of a client with `cache_bytes: 0` keep nothing, so a query that reads gives `:source_changed` once the object has changed. A query that runs keeps what it still needs beside that.
- **Bounded streaming**: `Vortex.stream!/2` defaults to `prefetch: 0` (pull-on-demand). Increasing `:batch_size` or `:prefetch` trades higher peak native memory for throughput.
- **S3 upload staging**: peak local disk equals the full encoded object (`staged_bytes`, bounded by `:max_staging_bytes`); peak upload RAM is bounded separately (`upload_buffer_bytes`): the object for a single request, or the parts sent at once, `:part_size` times `:upload_concurrency`, for multipart.

## Live inspection APIs

### `Vortex.Runtime.stats/0` (process-wide)

Returns a map spanning all sessions in the VM:

| Key | Unit | Meaning |
| --- | --- | --- |
| `:active_jobs` / `:job_capacity` | count | Admitted native async jobs and fixed cap (`16`) |
| `:prefetch_workers` / `:prefetch_capacity` | count | Active prefetch tasks and fixed cap (`16`) |
| `:files`, `:arrays`, `:plans`, `:cursors`, `:writers`, `:storage_clients`, `:jobs`, `:stages` | count | Live ERTS native resources (decremented on resource drop/GC) |
| `:array_bytes` | bytes | Sum of upstream `nbytes` estimates of live arrays (shared buffers may be counted more than once; lazy file-backed arrays may report `0` until executed) |
| `:reader_bytes` | bytes | Estimate of what open files keep of dictionaries and zone maps for later queries, at most 64 MiB |
| `:pending_cleanup` | count | Destructor work currently queued on blocking threads |
| `:cancellations`, `:timeouts`, `:busy_rejections` | count | Cumulative terminal runtime counters |

### `Vortex.Session.metrics/1` (per-session + runtime)

Separates `:session` (`active_jobs`, `queued_jobs`, `admitted`, `busy_rejections`, `max_active_jobs`, `max_queued`) from `:runtime` (`Vortex.Runtime.stats/0`).

### `Vortex.Storage.stats/1` (per storage client)

Returns `%{requests, bytes_fetched, cache_hits, pending_multipart_uploads, multipart_cleanup_failures}`.

## Telemetry reference (`Vortex.Telemetry.events/0`)

Every span emits `:start` and **exactly one** terminal event (`:stop` or `:exception`), whether an operation returns `{:ok, _}`, returns `{:error, %Vortex.Error{}}`, raises, or exits. Per-row loops are never instrumented. Paths, object keys, URLs, credentials and row values are never emitted.

| Event | Measurements (units) | Metadata keys |
| --- | --- | --- |
| `[:vortex, op, :start]` (`op` in `:open`, `:scan`, `:take`, `:write`) | `system_time` (`:native`) | `backend` |
| `[:vortex, op, :stop]` | `duration` (`:native`), plus optional `rows` (`:count`), `estimated_bytes` (`:byte`), `bytes_written` (`:byte`) | `backend` |
| `[:vortex, op, :exception]` | `duration` (`:native`) | `backend`, `code` |
| `[:vortex, :storage, :transfer]` | `attempts` (`:count`), `bytes_transferred` (`:byte`), `cache_hits` (`:count`) | `backend`, `operation`, `outcome` |
| `[:vortex, :runtime, :admission_rejected]` | `count` (`:count`) | `operation`, `scope` (`:session \| :runtime`) |
| `[:vortex, :runtime, :cancelled]` | `count` (`:count`) | `operation`, `reason` (`:explicit \| :timeout \| :native`) |
| `[:vortex, :writer, :outcome]` | `duration` (`:native`), optional `rows` (`:count`), `bytes_written` (`:byte`) | `backend`, `outcome` (`:committed \| :aborted \| :rolled_back \| :commit_unknown \| :failed`), `code` |

Convert `:native` durations with `System.convert_time_unit(duration, :native, :microsecond)`.

## Interpreting resident memory over time

For streaming workloads, record the median RSS during steady scans and the median
RSS of the same warmed VM before scanning. Subtract the baseline from the steady
measurement for each fixture size. Compare incremental RSS across sizes and
record peak and post-drain RSS separately. When the smaller increment is close
to baseline variation, collect more independent trials before drawing a conclusion.

Check the resource counters after the cursor and file have closed and consumers
have released their batches. RSS can reflect BEAM binary allocations, anonymous
native allocations, and mapped file pages. Resource counts, descriptor counts,
and the RSS slope help distinguish sustained retention from allocation reuse.
