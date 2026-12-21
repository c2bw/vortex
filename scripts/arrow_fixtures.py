#!/usr/bin/env python3
"""Generate a PyArrow stream or independently verify the Elixir output."""

import argparse
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc

FIXTURE = Path(__file__).resolve().parents[1] / "test" / "fixtures" / "arrow.stream"
FIELDS = [
    pa.field("id", pa.uint64(), nullable=False),
    pa.field("items", pa.list_(pa.int32()), metadata={b"origin": b"python"}),
]
SCHEMA = pa.schema(FIELDS)
EXPECTED = [{"id": 1, "items": [1, None]}, {"id": 2, "items": None}, {"id": 3, "items": []}]


def generate():
    table = pa.Table.from_pylist(EXPECTED, schema=SCHEMA)
    with ipc.new_stream(str(FIXTURE), SCHEMA) as writer:
        writer.write_table(table, max_chunksize=2)


def verify(path):
    with ipc.open_stream(path) as reader:
        assert reader.schema[0] == FIELDS[0]
        assert reader.schema[1].type == FIELDS[1].type
        assert reader.schema[1].nullable
        assert reader.read_all().to_pylist() == EXPECTED
    print("PyArrow verified Elixir IPC values and required uint64 schema")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify")
    args = parser.parse_args()
    verify(args.verify) if args.verify else generate()
