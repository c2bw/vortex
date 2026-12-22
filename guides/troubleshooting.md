# Troubleshooting Vortex

The [error reference](errors.md) explains every code. Use this decision tree to diagnose common failures quickly from the typed `%Vortex.Error{code: code}` or operational symptom.

```
Symptom / Error
├── Compilation or load fails
│   ├── "integrity check failed because the checksum of files does not match"
│   │   └─ A damaged download or a wrong mirror. Check VORTEX_PRECOMPILED_BASE_URL, and delete the cached
│   │      archive: ~/.cache/rustler_precompiled (Linux) or ~/Library/Caches/rustler_precompiled (macOS)
│   ├── "Error while downloading precompiled NIF"
│   │   └─ GitHub is out of reach. Set HTTPS_PROXY, or VORTEX_PRECOMPILED_BASE_URL to a mirror of the archives
│   ├── "no precompiled native library for ..."
│   │   └─ Install Rust and a C++ compiler, then VORTEX_BUILD_FROM_SOURCE=1 mix deps.compile vortex --force
│   ├── "lacks checksum-Elixir.Vortex.Native.exs"
│   │   └─ A mistake in the published package: please report it. Building from source works meanwhile
│   ├── "GLIBC_2.35 not found" when the library loads
│   │   └─ The system is older than Ubuntu 22.04 or Debian 12. Upgrade it, or build from source on it
│   ├── Compiling 0.1.0 runs Cargo or fails without it
│   │   └─ That package lacked its checksums. Upgrade to 0.1.1
│   ├── "failed to find tool" or "Unable to find libclang" in a source build
│   │   └─ Install a C++ compiler and libclang; on Alpine, apk add build-base clang-dev
│   └── Missing optional adapter (Explorer, Nx, Kino) -> :unsupported_operation
│       └─ Add {:explorer, ...}, {:nx, ...} or {:kino, ...} to your consuming app's deps
│
├── Opening or reading fails
│   ├── :invalid_format
│   │   ├─ Truncated file, bad magic, corrupt footer or malformed IPC frame
│   │   └─ Verify file size/checksum and producer edition (Vortex.Writer.options/0)
│   ├── :unsupported_type / :unsupported_operation
│   │   ├─ File uses a wire ID, codec or extension outside the pinned Vortex 0.97.0 build
│   │   └─ Inspect with `Vortex.layout/2` and `Vortex.capabilities/0`; rewrite under a frozen core edition
│   ├── :resource_limit
│   │   ├─ Result exceeded :max_rows, :max_bytes, :max_message_bytes or :max_staging_bytes (or OS ENOSPC)
│   │   └─ Switch eager read/collect to `Vortex.stream!/2`, narrow projection, or raise the explicit budget
│   ├── :internal
│   │   └─ The engine failed on something unexpected, most often a damaged file. The place is in the
│   │      [:vortex, :runtime, :panic] telemetry event; VORTEX_PRINT_PANICS=1 prints the message
│   ├── :schema_mismatch on a dataset
│   │   └─ The files differ in the named column; open the dataset with `missing: nil` if some only lack it
│   ├── :timeout / :cancelled / :busy
│   │   ├─ :busy -> Runtime (16 jobs) or Session max_active_jobs saturated and the queue is full, or the deadline passed in the queue (details.queued); nothing ran. Apply backpressure, raise the session cap or the timeout
│   │   ├─ :timeout -> Increase :timeout (or :total_timeout on stream!) or inspect slow remote storage
│   │   └─ :cancelled -> Owner exited, cursor timed out, or Cursor.cancel/1 was called
│   └── :not_found / :source_changed / :permission_denied / :io (remote)
│       ├─ :not_found -> No object with that key, or, with "the bucket does not exist", a wrong bucket name
│       ├─ :source_changed -> Remote object ETag/version changed mid-scan; reopen the object and retry
│       ├─ :permission_denied -> Expired STS token, bad key/secret, or 401/403; refresh them with `Vortex.Storage.update_credentials/2`
│       └─ :io -> Server ignored Range (returned 200), redirected, returned weak ETag, or exhausted retries
│
├── Writing returns :commit_unknown
│   ├── Local writer (details: %{published: true, durable: :unknown})
│   │   └─ Rename succeeded but parent directory fsync failed; file exists—do not blindly overwrite
│   ├── Local writer (details: %{state: :publishing})
│   │   └─ Call `Vortex.Writer.finish/2` again to observe final committed or aborted state
│   └── S3/R2 writer (details: %{write_id: id})
│       └─ Call `Vortex.Storage.reconcile(client, key, id)` before retrying; `{:ok, {:committed, size}}` confirms commit
│
├── High RSS or growing memory
│   ├── Check `Vortex.Runtime.stats/0`
│   │   ├─ Live `arrays` or `files` growing -> Processes still hold references; close files/cursors and trigger GC
│   │   ├─ `array_bytes` high on small slices -> Slices retain parent buffers; call `Vortex.Array.compact!/1` or project fewer columns
│   │   └─ `active_jobs` or `prefetch_workers` high -> Lower stream `:batch_size` / `:prefetch` (default 0)
│   └── Check BEAM vs native memory
│       └─ Avoid `to_rows!/2` on wide tables; prefer `to_columns!/2` or keep native arrays until final reduction
│
└── Excessive remote range traffic
    ├── Check `Vortex.Storage.stats/1` and `[:vortex, :storage, :transfer]` telemetry
    ├── Enable per-client `:cache_bytes` (default 8 MiB) instead of `cache_bytes: 0`
    ├── Push filters and projections into `Vortex.scan/1` before `collect!/2` or `stream!/2`
    └── Write files with larger `:chunk_rows` / `:chunk_bytes` and sorted filter columns for zone-map pruning
```

## Recovery checklist for uncertain commits

1. **Never delete or blindly overwrite** a destination after `:commit_unknown`.
2. For **local files**, inspect `error.details`:
   - `%{published: false}` confirms rollback (staging removed, previous destination intact).
   - `%{published: true, durable: :unknown}` confirms the destination was published; reopen and verify if needed.
   - `%{state: :publishing}` means rename is still in flight; call `Vortex.Writer.finish/2` again.
3. For **S3 / R2**, read `id = error.details.write_id` and call `Vortex.Storage.reconcile(client, key, id)`:
   - `{:ok, {:committed, bytes}}` confirms your write won.
   - `{:ok, :unconfirmed}` means the object is absent or holds a different write ID; inspect before retrying.
4. After an abrupt VM crash (`SIGKILL`), run `Vortex.Storage.cleanup_staging(staging_dir)` at startup to reclaim orphaned `.vortex-stage-*` directories without touching unrelated files.

## Sparse take and range traffic

Take limits cover index state and the decoded result size, including duplicate
positions. A small compressed or shared value can use much more memory after
expansion. Reduce the number of repeated positions per request or set an
explicit budget for the result you expect.

For remote queries, check fetched bytes alongside the number and size of range
requests. Repeated range fetches and compressed file layout can make transfer
bytes exceed the file size. Compare equivalent projections and keep the cache
and client configuration fixed when measuring a change.
