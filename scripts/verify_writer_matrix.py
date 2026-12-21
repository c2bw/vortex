#!/usr/bin/env python3
"""Independently reads every file produced by scripts/writer_matrix.exs."""
import pathlib
import sys

import vortex


def main(directory: str) -> int:
    failures = 0
    files = sorted(pathlib.Path(directory).glob("core*.vortex"))
    if not files:
        print("no files found", file=sys.stderr)
        return 1
    for path in files:
        table = vortex.open(str(path)).scan().read_all().to_arrow_array()
        ids = table.field("id").to_pylist()
        maybe = table.field("maybe").to_pylist()
        text = table.field("text").to_pylist()
        items = table.field("items").to_pylist()
        ok = (
            ids == list(range(20000))
            and maybe == [None if i % 5 == 0 else i * 3 for i in range(20000)]
            and text[19999] == f"status-{19999 % 7}-" + "x" * 40
            and items[5] == [0, 1, 2]
        )
        failures += not ok
        print(f"vortex-data {vortex.__version__} {path.name} {'ok' if ok else 'MISMATCH'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
