"""Python layer of bench/public.exs.

public.py convert <in.parquet> <out.vortex>
public.py run <manifest.tsv>    prints the same lines as the Rust layers
"""

import os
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
            source = vx.open(path, without_segment_cache=True)
        elif kind == "CASE":
            case, columns, filter, indices = parts
            columns = None if columns == "-" else columns.split(",")
            filter, indices = expression(filter), positions(indices)

            def read():
                return source.scan(columns, expr=filter, indices=indices).read_all()

            times = []
            for _ in range(WARMUP + samples):
                start = time.perf_counter_ns()
                result = read()
                times.append((time.perf_counter_ns() - start) // 1000)
                del result
            table = read().to_arrow_table()
            total = pc.sum(table[checksum]).as_py()
            times = ",".join(map(str, times[WARMUP:]))
            print(dataset, case, "python", table.num_rows, total, times, sep="\t")


if __name__ == "__main__":
    {"convert": convert, "run": run}[sys.argv[1]](*sys.argv[2:])
