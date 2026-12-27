"""Python layer of bench/public.exs.

public.py convert <in.parquet> <out.vortex>
public.py generate <nested-lists|nested-structs> <out.vortex>
public.py run <manifest.tsv>    prints the same lines as the Rust layers
"""

import os
import random
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import vortex as vx
import vortex.expr as ve

WARMUP = 2


def convert(source, target):
    vx.io.write(pq.read_table(source), target)


def generate(name, target):
    """A million random rows like those of upstream's random access benchmark."""
    rows = 1_000_000
    source = random.Random(42)

    def integers(count, dtype=pa.int64()):
        size = count * dtype.bit_width // 8
        return pa.Array.from_buffers(dtype, count, [None, pa.py_buffer(source.randbytes(size))])

    def floats():
        bits = pc.shift_right(integers(rows, pa.uint64()), pa.scalar(11, pa.uint64()))
        return pc.multiply(pc.cast(bits, pa.float64()), 2.0**-53)

    if name == "nested-lists":
        offsets = [0]
        for byte in integers(rows, pa.uint8()).to_pylist():
            offsets.append(offsets[-1] + byte % 20 + 1)
        values = pa.ListArray.from_arrays(pa.array(offsets, pa.int32()), integers(offsets[-1]))
        columns = {"id": pa.array(range(rows)), "values": values}
    else:
        inner = pa.StructArray.from_arrays([floats() for _ in "xyz"], ["x", "y", "z"])
        outer = pa.StructArray.from_arrays([integers(rows), floats(), inner], ["a", "b", "inner"])
        columns = {"id": pa.array(range(rows)), "metadata": outer}
    vx.io.write(pa.table(columns), target)


def expression(spec):
    if spec == "-":
        return None
    operator, name, value = spec.split(":")
    if operator == "gt":
        return ve.column(name) > float(value)
    if operator == "eq":
        return ve.column(name) == value
    raise ValueError(f"unknown filter: {spec}")


def positions(path):
    if path == "-":
        return None
    with open(path) as file:
        return vx.array(pa.array([int(row) for row in file], pa.uint64()))


def run(manifest):
    vx.set_worker_threads(int(os.environ["VORTEX_BENCH_WORKERS"]))
    samples = 0
    with open(manifest) as file:
        lines = [line.rstrip("\n").split("\t") for line in file]
    for kind, *parts in lines:
        if kind == "SAMPLES":
            samples = int(parts[0])
        elif kind == "FILE":
            dataset, path, checksum = parts
            # The binding has no segment cache either.
            opened = vx.open(path, without_segment_cache=True)
        elif kind == "CASE":
            case, columns, filter, indices, mode = parts
            columns = None if columns == "-" else columns.split(",")
            filter, indices = expression(filter), positions(indices)

            def read():
                source = opened
                if mode == "reopen":
                    source = vx.open(path, without_segment_cache=True)
                return source.scan(columns, expr=filter, indices=indices).read_all()

            times = []
            for _ in range(WARMUP + samples):
                start = time.perf_counter_ns()
                result = read()
                times.append((time.perf_counter_ns() - start) // 1000)
                del result
            table = read().to_arrow_table()
            total = float(pc.sum(table[checksum]).as_py())
            times = ",".join(map(str, times[WARMUP:]))
            print(dataset, case, "python", table.num_rows, total, times, sep="\t")


if __name__ == "__main__":
    {"convert": convert, "generate": generate, "run": run}[sys.argv[1]](*sys.argv[2:])
