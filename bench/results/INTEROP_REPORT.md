# Exchange with other programs

State: **PASS** on Linux x86-64. Measured at `1cae503`, and again with the source of the final library, `46ed89a`,
on 2026-12-22.

Other programs: `vortex-data` 0.97.0 (Python), PyArrow 26.0.1, DuckDB 2.0.1 with its own `vortex`
extension (`89091fc7df`), which is a separate build of Vortex.

## Matrix

    pip install -r scripts/fixtures-requirements.txt
    VORTEX_PYTHON=.../python mix test --only interop

`scripts/interop_matrix.py` lets each program write files and Arrow streams. Elixir reads them,
writes them again as Vortex and as Arrow, and the programs compare what comes back with their own
data. No result is only read by the implementation that wrote it.

| From | Through | Read by | Agree |
| --- | --- | --- | ---: |
| vortex-data | Elixir | PyArrow | 33 of 33 |
| vortex-data | Elixir | vortex-data | 32 of 32 |
| vortex-data | Elixir | DuckDB | 23 of 23 |
| PyArrow | Elixir | PyArrow | 35 of 35 |
| PyArrow | Elixir | vortex-data | 32 of 32 |
| PyArrow | Elixir | DuckDB | 23 of 23 |
| DuckDB | Elixir | the others | 2 of 2 |

The input covers three editions (`core2025.05.0`, `core2025.10.0`, `core2026.08.3`), Arrow streams
without compression and with LZ4 and Zstd, columns that are stored as sequences, constants, runs,
sparse values, dictionaries, bit-packed integers and compressed texts, nested and nullable types,
takes of scattered rows, large values and empty tables.

## Without Python

`test/contract/interop_files_test.exs` reads one small file of each program from
`test/fixtures/interop` in every run of the tests, on every platform.

## Limits

- Durations, fixed-size binaries and maps have no stored form in the editions of Vortex 0.97.0. They
  go through Arrow, or give `:unsupported_type` when written to a file. The matrix asserts this.
- The C++ and Java bindings were not tested. They use the same Rust crates.
- Reading every category of the upstream Python API is not the same as having all of its features.
  [The capability list](../../guides/capabilities.md) names what is missing.
