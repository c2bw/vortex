# Vortex for Elixir

[![Hex version](https://img.shields.io/hexpm/v/vortex.svg)](https://hex.pm/packages/vortex)
[![Documentation](https://img.shields.io/badge/hex-docs-blue.svg)](https://hexdocs.pm/vortex)

Read, query and write [Vortex](https://vortex.dev) columnar files from Elixir. Filters, column selection and aggregates run in the official Rust engine and skip data that cannot match.

```elixir
require Vortex

Vortex.write!("events.vortex",
  id: 1..4,
  status: [200, 500, nil, 503],
  duration_ms: [11, 72, 4, 95]
)

rows =
  Vortex.read!("events.vortex",
    columns: [:id, seconds: Vortex.expr(duration_ms / 1000)],
    where: Vortex.expr(status >= 500)
  )
  |> Vortex.Array.to_rows!()

[%{"id" => 2, "seconds" => 0.072}, %{"id" => 4, "seconds" => 0.095}] = rows
```

- **Close to plain Rust speed**: see [performance](#performance).
- **Larger than memory**: streams for reading and writing, and limits that turn an oversized result into an error.
- **Grouping and aggregates** in native code, over one file or many.
- **Many files**: `Vortex.Dataset` queries a folder of files as one table, with `year=2026` folders as columns.
- **Remote files**: HTTP and S3-compatible storage, fetching only the byte ranges a query needs.
- **Works with** Explorer, Nx, Kino and Arrow.

New here? Start with the [getting started guide](guides/getting_started.md).

## Installation

Add `vortex` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:vortex, "~> 0.1.0"}
  ]
end
```

You need Elixir 1.17 or later and OTP 27 or later. On these platforms you need nothing else: compiling downloads a precompiled native library from the [GitHub release](https://github.com/c2bw/vortex/releases) and verifies it against the checksums in the package.

| System | Processors |
| --- | --- |
| Linux with glibc 2.35 or later (Ubuntu 22.04, Debian 12 or newer) | x86-64, arm64 |
| Alpine Linux | x86-64, arm64 |
| macOS | Apple silicon |

Elsewhere, compiling stops and tells you to build the library yourself. Install [Rust](https://rustup.rs) 1.97.1 and a C++ compiler (`apk add build-base clang-dev` on Alpine), then:

```sh
VORTEX_BUILD_FROM_SOURCE=1 mix deps.compile vortex --force
```

This takes several minutes. Keep the variable set for later builds, or put `config :rustler_precompiled, :force_build, vortex: true` in your configuration. Windows is not tested. If you use Vortex from Git instead of Hex, it is always built from source.

To download the library from your own server, set `VORTEX_PRECOMPILED_BASE_URL` to the folder with the release's archives. If installing fails, see [troubleshooting](guides/troubleshooting.md).

Until 1.0, the API may change between minor versions, and the [changelog](CHANGELOG.md) will say how. [Compatibility](guides/compatibility.md) describes what you can rely on, and which parts are experimental.

## Query an open file

Open a file to run several queries, or to stream a result that does not fit in memory:

```elixir
Vortex.with_file!("events.vortex", fn file ->
  errors = Vortex.filter(file, Vortex.expr(status >= 500))

  2 = Vortex.count!(errors)
  95 = Vortex.max!(errors, :duration_ms)
  %{rows: 2, mean: 83.5} = Vortex.aggregate!(errors, rows: :count, mean: {:mean, :duration_ms})

  # A table with the columns status, rows and slowest.
  Vortex.group_by!(file, :status, rows: :count, slowest: {:max, :duration_ms})

  # The two slowest requests.
  Vortex.top!(file, 2, desc: :duration_ms)

  errors
  |> Vortex.select([:id, :duration_ms])
  |> Vortex.stream!(batch_size: 10_000)
  |> Enum.each(fn batch -> IO.inspect(Vortex.Array.to_columns!(batch)) end)
end)
```

A dataset runs the same queries over many files, several at a time:

```elixir
events = Vortex.Dataset.open!("events*.vortex")
4 = Vortex.count!(events)
```

Do not modify a local file while it is open.

## Read remote files

```elixir
{:ok, client} = Vortex.Storage.new(endpoint: "https://objects.example.com/archive")

client
|> Vortex.Storage.object("events.vortex")
|> Vortex.read!(columns: [:id], where: Vortex.expr(status >= 500))
```

The server must support range requests and strong ETags. S3-compatible storage can also be written to. It is tested against an emulator and a self-hosted S3-compatible server, not yet against Amazon S3 or Cloudflare R2. See the [remote guide](guides/remote_and_python_migration.md) for credentials and setup.

## Performance

Medians from one Linux machine; measure your own workload.

| Operation | Plain Rust | This library |
| --- | --- | --- |
| Read 10M rows | 28-33 ms | 28-29 ms |
| Read the 1% of 10M rows that match a filter | 7-8 ms | 10 ms |
| Write 1M rows of six columns | 81 ms | 86 ms |
| Count 1M rows by a column with 1,000 values | | 8 ms |

These work on native tables. Converting to and from Elixir terms costs extra: the filtered read took 17 ms with its result as Elixir lists, and writing the million rows from Elixir lists 0.6 s. Filter and select before converting, and use `Vortex.Array.from_buffer/3` or Arrow for bulk input.

Memory is not constant over the size of the file. Streaming 100M rows took 29 to 80 MiB more than an idle VM, and 1M rows 10 to 44 MiB; other work took up to 0.5 GB. It goes back to the system within seconds. See the [memory study](https://github.com/c2bw/vortex/blob/main/bench/results/RELIABILITY_REPORT.md), and try your own files when planning capacity.

## Documentation

- [Getting started](guides/getting_started.md), and a [Livebook](livebooks/vortex.livemd) to run
- [When to use Vortex](guides/choosing.md), and when Explorer, DuckDB, Parquet or plain lists
- [Remote storage, and moving from Python](guides/remote_and_python_migration.md)
- [Operations](guides/operations.md), [memory and metrics](guides/memory_and_metrics.md), [errors](guides/errors.md) and [troubleshooting](guides/troubleshooting.md)
- [Compatibility](guides/compatibility.md), [supported features](guides/capabilities.md) and [type conversions](guides/schema_fidelity.md)
- [Example applications](examples/consumer/README.md) with Explorer, Nx, Kino and Phoenix

To work on the library itself, see [CONTRIBUTING](https://github.com/c2bw/vortex/blob/main/CONTRIBUTING.md).

## License

MIT, see [LICENSE](LICENSE). The precompiled library contains Rust crates under their own licenses, listed in [THIRD_PARTY_NOTICES.txt](https://github.com/c2bw/vortex/blob/main/THIRD_PARTY_NOTICES.txt).
