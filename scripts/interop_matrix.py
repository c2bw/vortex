#!/usr/bin/env python3
"""Exchange data between Elixir and other programs, in both directions.

produce DIR: vortex-data, PyArrow and DuckDB write the input of test/interop/matrix_test.exs.
fixtures:    they write test/fixtures/interop, which test/contract/interop_files_test.exs reads.
verify DIR:  the same programs read what that test wrote, and compare it with their own data.

No result is only read by the implementation that wrote it. DuckDB brings its own build of
Vortex, downloads it as an extension, and is left out when its Python package is missing.
"""

from datetime import date, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import random
import sys

import pyarrow as pa
import pyarrow.compute as pc
import vortex

from schema_fidelity import cases

try:
    import duckdb
except ImportError:
    duckdb = None

EDITIONS = ["core2025.05.0", "core2025.10.0", "core2026.08.3"]
ROWS = 60_000
# vortex-data 0.97.0 cannot write these to a file. PyArrow still exchanges them as Arrow IPC.
NOT_IN_PYTHON_FILES = {"fixed_binary_4", "duration_ms"}
DUCK = """
  select i as id, case when i % 5 = 0 then null else 'text ' || (i % 90) end as text, i / 8.0 as ratio,
    date '2020-01-01' + (i % 4000)::int as day, (i * 100 + 7)::decimal(18, 2) as amount, i % 3 = 0 as flag,
    [i, null] as items, {'a': i, 'b': 'x' || i} as nested
  from range(10000) as t(i)
"""


def encodings():
    """Columns that the writers of Vortex store in different ways."""
    rng = random.Random(7)
    ids = range(ROWS)
    return pa.table({
        "sequence": pa.array(ids, pa.uint64()),
        "constant": pa.array([42] * ROWS, pa.int32()),
        "runs": pa.array([i // 1000 for i in ids], pa.int64()),
        "sparse": pa.array([i if i % 997 == 0 else 0 for i in ids], pa.int64()),
        "mostly_null": pa.array([i if i % 991 == 0 else None for i in ids], pa.int32()),
        "small": pa.array([rng.randrange(-60, 60) for _ in ids], pa.int64()),
        "wide": pa.array([rng.getrandbits(64) for _ in ids], pa.uint64()),
        "prices": pa.array([rng.randrange(10**6) / 100 for _ in ids], pa.float64()),
        "noise": pa.array([rng.random() for _ in ids], pa.float64()),
        "category": pa.array([f"category {rng.randrange(20)}" for _ in ids]),
        "text": pa.array([f"https://example.com/päge/{rng.getrandbits(40):x}?q={i}" for i in ids]),
        "flags": pa.array([rng.random() < 0.1 for _ in ids]),
        "time": pa.array([1_700_000_000_000_000 + i * 1_000_003 for i in ids], pa.timestamp("us", tz="UTC")),
        "amount": pa.array([Decimal(rng.randrange(10**9)).scaleb(-2) for _ in ids], pa.decimal128(12, 2)),
    })


def large_values():
    """Values from nothing to 3 MiB in one column."""
    rng = random.Random(8)
    sizes = [0, 1, 12, 13, 70_000, 3 << 20, None, 5]
    return pa.table({
        "id": pa.array(range(len(sizes)), pa.int32()),
        "bytes": pa.array([None if n is None else rng.randbytes(n) for n in sizes], pa.binary()),
        "text": pa.array([None if n is None else "é" * n for n in sizes], pa.string()),
    })


def empty():
    return pa.table({
        "id": pa.array([], pa.uint64()), "text": pa.array([], pa.string()),
        "items": pa.array([], pa.list_(pa.int32())),
    })


def tables():
    yield "encodings", encodings()
    yield "large_values", large_values()
    yield "empty", empty()
    for name, field, values in cases():
        yield f"type-{name}", pa.Table.from_arrays(
            [pa.array(values, type=field.type)], schema=pa.schema([field]),
        )


def read_vortex(path):
    array = vortex.open(str(path)).scan().read_all().to_arrow_array()
    array = array.combine_chunks() if isinstance(array, pa.ChunkedArray) else array
    return {name.name: array.field(i).to_pylist() for i, name in enumerate(array.type)}


def read_ipc(path):
    return pa.ipc.open_stream(path.read_bytes()).read_all().to_pydict()


def read_duck(connection, path):
    return connection.sql(f"select * from read_vortex('{path}')").to_arrow_table().to_pydict()


def connect():
    if duckdb is None:
        return None
    connection = duckdb.connect()
    connection.execute("set timezone = 'UTC'")
    connection.execute("install vortex; load vortex")
    return connection


def produce(directory):
    for name, table in tables():
        for compression in ["lz4", "zstd", None] if name == "encodings" else ["zstd"]:
            options = pa.ipc.IpcWriteOptions(compression=compression)
            path = directory / f"{name}.{compression}.arrows"
            with pa.ipc.new_stream(path, table.schema, options=options) as writer:
                writer.write_table(table, max_chunksize=25_000)
        if name.removeprefix("type-") in NOT_IN_PYTHON_FILES:
            continue
        for edition in EDITIONS if name == "encodings" else EDITIONS[-1:]:
            vortex.io.write(table, str(directory / f"{name}.{edition}.vortex"), edition=edition)

    versions = {"vortex-data": vortex.__version__, "pyarrow": pa.__version__}
    if connection := connect():
        connection.execute(f"copy ({DUCK}) to '{directory}/duckdb.{EDITIONS[-1]}.vortex' (format vortex)")
        versions["duckdb"] = duckdb.__version__
    (directory / "versions.json").write_text(json.dumps(versions))
    print("Written by", versions)


def fixtures():
    """Small files for tests without Python, and who wrote them. Only for a new version of one."""
    directory = Path(__file__).resolve().parents[1] / "test" / "fixtures" / "interop"
    directory.mkdir(exist_ok=True)
    table = encodings().slice(0, 3000)
    vortex.io.write(table, str(directory / "python.vortex"), edition=EDITIONS[-1])
    options = pa.ipc.IpcWriteOptions(compression="zstd")
    with pa.ipc.new_stream(directory / "pyarrow.arrows", table.schema, options=options) as writer:
        writer.write_table(table)
    connection = connect()
    (directory / "duckdb.vortex").unlink(missing_ok=True)
    connection.execute(f"copy ({DUCK} limit 3000) to '{directory}/duckdb.vortex' (format vortex)")
    extension = "select extension_version from duckdb_extensions() where extension_name = 'vortex'"
    files = {
        "python.vortex": f"vortex-data {vortex.__version__}, edition {EDITIONS[-1]}",
        "pyarrow.arrows": f"pyarrow {pa.__version__}, Arrow IPC stream with zstd",
        "duckdb.vortex": f"duckdb {duckdb.__version__}, vortex extension {connection.sql(extension).fetchall()[0][0]}",
    }
    (directory / "producers.json").write_text(json.dumps({
        name: {"producer": producer, "sha256": hashlib.sha256((directory / name).read_bytes()).hexdigest()}
        for name, producer in files.items()
    }, indent=2) + "\n")


def same(actual, expected, what):
    for column in expected:
        # By text, so that signed zeros and NaN count.
        if repr(actual.get(column)) != repr(expected[column]):
            print(f"MISMATCH {what} column {column}")
            return False
    return list(actual) == list(expected)


def verify(directory):
    results = {}
    connection = connect()
    # DuckDB has no such types, or other values for them.
    unlike_duck = {
        "empty", "type-null", "type-decimal256", "type-fixed_binary_4", "type-uuid", "type-map", "type-date64",
        "type-timestamp_ns", "type-time64_ns", "type-time32_s", "type-timestamp_us_tz", "type-duration_ms",
    }

    def check(kind, what, ok):
        results.setdefault(kind, []).append(ok)
        if not ok:
            print("FAIL", kind, what)

    for name, table in tables():
        expected = table.to_pydict()
        sources = sorted(directory.glob(f"{name}.*.vortex")) + sorted(directory.glob(f"{name}.*.arrows"))
        assert sources, name
        for source in sources:
            assert list((directory / "back").glob(source.name + ".*")), source
            origin = "vortex-data" if source.suffix == ".vortex" else "PyArrow"
            for back in sorted((directory / "back").glob(source.name + ".*")):
                if back.suffix == ".arrows":
                    check(f"{origin} -> Elixir -> PyArrow", back.name, same(read_ipc(back), expected, back.name))
                    continue
                if name.removeprefix("type-") not in {"duration_ms", "fixed_binary_4"}:
                    check(f"{origin} -> Elixir -> vortex-data", back.name, same(read_vortex(back), expected, back.name))
                if connection and name not in unlike_duck:
                    check(f"{origin} -> Elixir -> DuckDB", back.name, same(read_duck(connection, back), expected, back.name))

    table = encodings()
    rows = pa.array([59_999, 0, 31_337, 31_337, 5])
    taken = read_ipc(directory / "back" / "take.arrows")
    check("sparse selections", "take", same(taken, table.take(rows).to_pydict(), "take"))
    mask = pc.and_(pc.equal(table["category"], "category 3"), pc.less(table["prices"], 500.0))
    kept = read_ipc(directory / "back" / "filter.arrows")
    check("sparse selections", "filter", same(kept, table.filter(mask).to_pydict(), "filter"))

    if connection:
        expected = connection.sql(DUCK).to_arrow_table().to_pydict()
        assert expected["day"][1] == date(2020, 1, 1) + timedelta(1)
        for back in sorted((directory / "back").glob("duckdb.*")):
            read = read_ipc(back) if back.suffix == ".arrows" else read_duck(connection, back)
            check("DuckDB -> Elixir -> others", back.name, same(read, expected, back.name))

    for kind, passed in results.items():
        print(f"{kind}: {sum(passed)} of {len(passed)}")
    return 0 if results and all(map(all, results.values())) else 1


if __name__ == "__main__":
    if sys.argv[1:] == ["fixtures"]:
        sys.exit(fixtures())
    command, folder = sys.argv[1:]
    sys.exit({"produce": produce, "verify": verify}[command](Path(folder).resolve()))
