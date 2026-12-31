# Remote Storage Setup and Python Migration

## Remote HTTP, S3 and Cloudflare R2 setup

Remote access always goes through an explicit `Vortex.Storage` client. Ordinary strings passed to `Vortex.open/2` are always treated as local filesystem paths—never parsed as URLs.

### HTTP range server

```elixir
{:ok, client} =
  Vortex.Storage.new(
    endpoint: "https://objects.example.com/archive",
    cache_bytes: 16 * 1024 * 1024,
    request_timeout: 15_000
  )

source = Vortex.Storage.object(client, "2026/events.vortex")

Vortex.with_file!(source, fn file ->
  file |> Vortex.scan() |> Vortex.select(["id"]) |> Vortex.collect!()
end)

:ok = Vortex.Storage.close(client)
```

Requirements for HTTP endpoints:
- HTTPS is enforced unless `allow_http: true` is passed explicitly (intended for local test servers).
- Servers must return `206 Partial Content` with exact `Content-Range`, matching `Content-Length`, and a strong `ETag`. Weak ETags, `200 OK` full-object fallbacks and redirects are rejected.
- Every follow-up read sends `If-Match` and verifies the response identity; same-length replacements fail with `:source_changed`.

### S3-compatible and Cloudflare R2

```elixir
# Cloudflare R2 (reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN by default)
{:ok, r2} =
  Vortex.Storage.r2(
    System.fetch_env!("VORTEX_R2_ACCOUNT"),
    System.fetch_env!("VORTEX_R2_BUCKET"),
    staging_dir: "/var/tmp/vortex-staging"
  )

# Generic S3-compatible endpoint
{:ok, s3} =
  Vortex.Storage.new(
    backend: :s3,
    endpoint: "https://s3.us-east-1.amazonaws.com",
    bucket: "my-bucket",
    region: "us-east-1",
    credentials: {access_key, secret_key, session_token},
    staging_dir: "/var/tmp/vortex-staging"
  )
```

- Requests address objects as `endpoint/bucket/key` (path style), which self-hosted servers expect.
- Keys are used exactly as given, also those with `%`, `~` or `#`. A key with an empty, `.` or `..` part, such as `a//b.vortex`, or a control character is listed, but cannot be opened, written or deleted here.
- Versions 0.1.0 and 0.1.1 stored some characters percent-encoded: ``% ~ # * ? | \ ^ " ` < > [ ] { }``. Such objects keep their names. `Vortex.Storage.list/3` returns them, for example `100%25.vortex` for what was written as `100%.vortex`, and they open by that name. Partition values in such names are read as they are (`a%3Ab`), so write those datasets again.
- Writes are create-only (`If-None-Match: *`) unless `overwrite: true` is set.
- Objects larger than `:multipart_threshold` (default 64 MiB) use multipart upload with `:part_size` (5–64 MiB, default 8 MiB), of which `:upload_concurrency` are sent at once (1–16, default 4).
- `Vortex.Storage.list/3` lists objects and `Vortex.Storage.delete/3` deletes one, given its exact key. Only the `:s3` backend has them. Deleting needs the `s3:DeleteObject` permission, and a bucket with versioning normally keeps the older versions behind a delete marker.
- Configure a bucket lifecycle rule to abort incomplete multipart uploads in case an initiation response is lost before an upload ID is returned.
- Call `Vortex.Storage.cleanup_staging/1` at application startup on `:staging_dir` to remove any `.vortex-stage-*` orphans left by an abrupt process crash.
- Servers differ, for example in create-only writes. `scripts/s3_live.py` in the repository checks one in a few minutes, in a new folder of a test bucket; see its header for the settings.

## Migrating from Python `vortex-data`

Elixir `Vortex` pins Vortex `0.97.0` and Arrow `60.2.0` and covers all upstream Tier 0–2 capabilities with BEAM-native errors, explicit budgets, deadlines, cancellation and pull streams.

| Python `vortex-data` | Elixir `Vortex` | Notes |
| --- | --- | --- |
| `vortex.open(path)` | `Vortex.open!(path)` / `Vortex.with_file!(path, fun)` | Scoped close recommended; remote sources use `Vortex.Storage.object/2` |
| `vortex.io.write(arr, path)` | `Vortex.write(path, arr, opts)` / `Vortex.Writer` | Create-only by default; atomic rename + fsync; `:edition`, `:compression`, `:column_compression` |
| `vf.scan(projection=..., expr=..., limit=...)` | `file \|> Vortex.scan() \|> Vortex.filter(expr) \|> Vortex.select(cols) \|> Vortex.limit(n)` | Immutable plan; `Vortex.collect!/2` or lazy `Vortex.stream!/2` |
| `vf.scan(indices=...)` | `Vortex.take(file, indices, opts)` | Preserves requested order and duplicates with logical byte budgets |
| `vortex.expr.column("a") >= 500` | `Vortex.Expr.gte(col("a"), 500)` | The value takes the column's dtype; `lit(500, :u16)` states one; `path(["a", "b"])` for nested fields |
| `arr.to_arrow_array()` / `vortex.array(pa_arr)` | `Vortex.Arrow.to_ipc_stream!/2`, `from_ipc_stream/2`, `read_ipc_file/2`, `write_ipc_file/3` | Portable Arrow IPC (LZ4/Zstd supported); `strict: true` reports lossy field paths |
| `vortex.compress(arr)` / `arr.to_canonical()` | `Vortex.Array.compress/1`, `canonicalize/1`, `compact/1` | Native array transforms |
| `arr.display_tree()` / `vf.layout` | `Vortex.Array.tree/2` / `Vortex.layout/2` | Bounded depth/node counts; `layout/2` reads footer only |
| `vortex.serde.encode_ipc_array_buffers` | `Vortex.IPC.to_stream!/2` / `from_stream/2` / `stream_from!/2` | Upstream `vortex-ipc` 0.97.0 wire format, distinct from `Vortex.Arrow` |
| `expr.serialize()` | `Vortex.Expr.to_upstream/2` / `from_upstream/1` | Upstream `vortex.expr` protobuf; `to_portable/1` is Elixir-private JSON |
| `pa.dataset` / `to_polars()` / `to_numpy()` | `Vortex.Explorer`, `Vortex.Nx`, `Vortex.Kino` | Optional adapters; core package has no Explorer/Nx/Kino dependency |

### Known Python-specific differences

- **No public raw C Data pointer API**: `Vortex.Arrow` uses Arrow IPC publicly; the Rust C Data / C Stream bridge stays internal to guarantee BEAM memory safety.
- **Explicit budgets and deadlines**: eager reads, takes, conversions and IPC decoders enforce `:max_rows`, `:max_bytes` and `:timeout` rather than unbounded allocation.
- **No list element-by-index expression**: upstream Vortex `0.97.0` does not expose a list element-at-index scalar function (`list_length` and `list_contains` are supported).
- **Datasets**: `Vortex.Dataset` queries many files as one, also all objects below an S3 prefix with `Vortex.Dataset.open(Vortex.Storage.object(client, "events/"))`. Table catalogs and joins are not included.

## Verify a migration over multiple routes

Use the same filter, projection, null handling, and row order when comparing an
Elixir result to Python. The E7 example selects the failure IDs and durations
from one million events. Its digest hashes each ordered pair as a little-endian
64-bit ID followed by a little-endian 32-bit duration. The provider rehearsal
compares the local and HTTP routes to the provider result and downloads the
published Vortex file for independent verification in Python. Use a disposable,
authorized run prefix for live provider checks.
