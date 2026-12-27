"""DuckDB layers of bench/clickbench.exs.

clickbench.py run <queries.json> <hits.vortex> <hits.parquet>    prints one line of JSON per query and layer
"""

import json
import os
import sys
import time

import duckdb


def plain(value):
    return value.isoformat() if hasattr(value, "isoformat") else value


def run(queries, vortex, parquet):
    with open(queries) as file:
        spec = json.load(file)
    connection = duckdb.connect()
    connection.execute("install vortex; load vortex")
    connection.execute(f"set threads = {int(os.environ['VORTEX_BENCH_WORKERS'])}")
    # The other layers read the file in every call too.
    connection.execute("set enable_external_file_cache = false")
    for layer, source in ("duckdb_vortex", f"read_vortex('{vortex}')"), ("duckdb_parquet", f"'{parquet}'"):
        connection.execute(f"create or replace view hits as select * from {source}")
        for query in spec["queries"]:
            times = []
            for _ in range(spec["warmup"] + spec["samples"]):
                start = time.perf_counter_ns()
                cursor = connection.execute(query["sql"])
                rows = cursor.fetchall()
                times.append((time.perf_counter_ns() - start) // 1000)
            names = [column[0] for column in cursor.description]
            checks = [[plain(row[names.index(name)]) for row in rows] for name in query["check"]]
            result = {"query": query["name"], "layer": layer, "checks": checks, "times": times[spec["warmup"] :]}
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    {"run": run}[sys.argv[1]](*sys.argv[2:])
