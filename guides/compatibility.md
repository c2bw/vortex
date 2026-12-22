# Compatibility

What you can rely on when you upgrade, what may change, and which systems and files are supported.

## Versions

Vortex follows [semantic versioning](https://semver.org). Until 1.0, a minor version (0.x) may
change the API, and the [changelog](../CHANGELOG.md) lists each change. A patch version does not
break code that uses stable functions as documented. From 1.0 on, only a major version may.

| Class | What exists in it | What may change |
| --- | --- | --- |
| **Stable** | Everything that is not listed below | Nothing that breaks documented use, except in a major version (before 1.0: a minor one) |
| **Preview** | S3-compatible storage | Works and is tested, but not yet on every service it is meant for. Behavior may be corrected in a minor version |
| **Experimental** | `Vortex.Codec`, `Vortex.ArrowView`, `Vortex.Kino` | Anything, in any version. The module documentation says so |

The [capability matrix](capabilities.md) gives the class of each feature. It also lists what does
not exist: *unsupported* features are not planned, *deferred* ones may come later, and
*internal-only* ones are used by the library itself.

The stable contract of a function is its arguments, options and defaults, the shape of its
result, the `:code` of its errors, who owns a resource, and what limits and deadlines cover. These
are not part of it:

- the text of error messages, of `inspect/1` and of logs;
- keys that a map gains, as in `Vortex.Runtime.stats/0`, telemetry metadata or error details:
  match only on those you use;
- names of encodings and layouts, and what `Vortex.explain/1`, `Vortex.layout/2`,
  `Vortex.Array.tree/2` and `Vortex.Array.encoding/1` show of them. They follow the engine;
- the size of written files, the order of rows where the documentation promises none, the number
  of batches, and the last digits of variances;
- modules and functions without documentation;
- the fields of structs, except those of `Vortex.Error`. Use the functions for the others.

## Deprecation

A stable function is deprecated before it is removed. It keeps working for at least one minor
version, with a warning from the compiler that names the replacement, and goes only in a major
version (before 1.0: in a later minor one).

## Elixir, OTP and systems

| | Supported | Tested |
| --- | --- | --- |
| Elixir | 1.17 or later | 1.17 and 1.20 in every check |
| OTP | 27 or later | 27 and 29 in every check |
| Linux with glibc 2.35 or later | x86-64, arm64 | Each release |
| Linux with musl (Alpine) | x86-64, arm64 | Each release |
| macOS on Apple silicon | arm64 | Each release |

A minor version may drop an Elixir or OTP version that its own project no longer supports, and the
changelog will say so. Other systems can [build from source](../README.md#installation) but are not
tested. Windows and macOS on Intel are not supported.

## Files

- **Older files.** Every version reads the files of all earlier versions. Files written by each
  release are kept, and every check reads them.
- **Older readers.** A file is written in an *edition*, a fixed set of encodings, by default
  `"core2026.08.3"`. Any Vortex reader that knows the edition can read it, in any language. For an
  older reader choose an older edition; `Vortex.Writer.options/0` lists them:

      Vortex.write("events.vortex", data, edition: "core2025.05.0")

  The default edition may become a newer one in a minor version. Set `:edition` if other programs
  read your files and are upgraded later than yours.
- **Unknown encodings.** A file with an encoding that this version does not know fails to open or
  read with a typed error. Nothing is skipped or guessed.
- **Unknown extension types.** They can be read, passed on and unwrapped with
  `Vortex.Array.extension_storage/1`, but not converted to terms. Writing them needs
  `allow_unknown_extensions: true`.
- **Not in files.** No edition has durations or binaries of a fixed size, and this library does
  not write maps. All three can be passed on as Arrow or Vortex IPC.

Arrow IPC is a stable format, and `Vortex.Arrow` reads and writes it for any Arrow
implementation. The bytes of `Vortex.IPC` are only sure to be readable by the same version of
Vortex: use them between running programs, not to keep data.

## The engine

Each release pins one version of the Rust engine (`Vortex.version/0`) and of Arrow. An upgrade of
either comes with a minor version, and is checked first by reading all kept files, by exchanging
files with the Python package, PyArrow and DuckDB, and by comparing the benchmarks. A new version
of the engine may change encodings, file sizes and speed. It does not change the edition you chose.
