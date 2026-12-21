# Changelog

Until 1.0, minor versions may change the API. Such changes are listed here.

## 0.1.2 (2026-12-22)

- **Added**: `Vortex.Storage.delete/3` deletes one object from S3-compatible storage.
- **Fixed**: S3 keys are now used exactly as given. Before, the characters ``% ~ # * ? | \ ^ " ` < > [ ] { }`` were stored percent-encoded, so that listed keys with them could not be opened, nor could datasets partitioned by values such as `a:b`, and such objects of other programs were out of reach. An object that 0.1.0 or 0.1.1 wrote under such a key keeps its encoded name, for example `100%25.vortex` for `100%.vortex`: open it by the name that `Vortex.Storage.list/3` returns. Write affected partitioned datasets again, since their values would be read as `a%3Ab`.
- **Fixed**: on a busy machine, a call that passed its deadline could return `:cancelled`, which is not retryable, instead of `:timeout`.

## 0.1.1 (2026-12-21)

The API is the same as in 0.1.0.

- **Fixed**: installing from Hex now downloads the precompiled native library on supported platforms. The package of 0.1.0 lacked the checksums, and its release the libraries, so installing it compiled Rust for minutes and failed without Rust.
- **Changed**: a package never starts compiling Rust by itself. On other platforms, installing stops and says how to build from source with `VORTEX_BUILD_FROM_SOURCE=1`.
- **Fixed**: `config :rustler_precompiled, :force_build, vortex: true` builds from source, as the message of a failed download says.

## 0.1.0 (2026-12-21)

First release, built on Vortex 0.97.0 and Arrow Rust 60.2.0.

- **Reading**: `Vortex.read/2` with `:columns`, `:where` and `:limit`, `Vortex.take/3` by row number, and `Vortex.stream!/2` and `Vortex.Cursor` for results larger than memory. Reads have row, byte and time limits.
- **Queries**: `filter`, `select`, `with_columns`, `rename`, `limit` and `row_range`, with `count`, `sum`, `min` and `max`. `Vortex.top/4` returns the first rows in an order. `Vortex.group_by/4` groups rows by any columns, and `Vortex.aggregate/3` computes several results in one pass, including quantiles, distinct counts and standard deviations, each with its own condition if needed. `Vortex.expr/1` writes conditions and computations with Elixir's operators, including text, regular expressions, rounding, dates, time buckets and time zones; `Vortex.Expr` has the same as functions.
- **Tables in memory**: `Vortex.Array` filters, sorts, groups, appends and converts tables without leaving native code.
- **Writing**: `Vortex.write/3` accepts columns, rows, arrays, queries, datasets and streams of rows or batches. Types are inferred, also for nested, uneven and mixed values. Files appear complete or not at all, may carry metadata of your own, and can be split into folders with `:partition_by`. Compression and format edition are configurable.
- **Datasets**: `Vortex.Dataset` queries many files as one and reads several at a time, also under a `Vortex.Session`. `key=value` folders become columns, filters on them skip files, and files may lack columns.
- **Types**: integers, floats, strings, binaries, booleans, lists, structs, decimals, dates, times, timestamps, UUIDs and extension types. Dates, times and decimals use Elixir's structs.
- **Remote storage**: `Vortex.Storage` reads over HTTP and reads and writes S3-compatible storage, including Cloudflare R2 endpoints, with range requests, listing, multipart uploads and replaceable credentials.
- **Interoperability**: `Vortex.Arrow` (IPC files and streams), `Vortex.IPC`, `Vortex.Explorer`, `Vortex.Nx`, `Vortex.Kino` and `Table.Reader`.
- **Operations**: `Vortex.Session` limits concurrent work, `Vortex.Runtime` reports resource use, and `Vortex.Telemetry` lists the events.
- **Experimental**: `Vortex.Codec` and `Vortex.ArrowView`.
- **Precompiled libraries** for Linux x86-64 and arm64 (glibc 2.35 or later, or Alpine) and macOS on Apple silicon.
