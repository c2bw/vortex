#!/usr/bin/env python3
"""Regenerate independent fixtures or verify the projected Rust output."""

import argparse
import hashlib
import json
from pathlib import Path
import random

import pyarrow as pa
import vortex

FIXTURES = Path(__file__).resolve().parents[1] / "test" / "fixtures"
SCHEMA = pa.schema([
    pa.field("id", pa.uint64(), nullable=False),
    pa.field("status", pa.uint16()),
    pa.field("duration_ms", pa.uint32(), nullable=False),
])
EDITION = "core2026.08.3"
ROWS = [
    {"id": 1, "status": 200, "duration_ms": 11},
    {"id": 2, "status": 500, "duration_ms": 72},
    {"id": 3, "status": None, "duration_ms": 4},
    {"id": 4, "status": 503, "duration_ms": 95},
]


def generate():
    for name, sizes in [("reference", [4]), ("reference_batches", [1, 2, 1]), ("empty", [])]:
        offset = 0
        batches = []
        for size in sizes:
            batches.append(pa.RecordBatch.from_pylist(ROWS[offset:offset + size], schema=SCHEMA))
            offset += size
        reader = pa.RecordBatchReader.from_batches(SCHEMA, batches)
        vortex.io.write(reader, str(FIXTURES / f"{name}.vortex"), edition=EDITION)

    boundary = pa.table({
        "max_u64": pa.array([(1 << 64) - 1, None], type=pa.uint64()),
        "bytes": pa.array([b"\x00\xff", b""], type=pa.binary()),
        "text": pa.array(["caffè", None], type=pa.string()),
    })
    vortex.io.write(boundary, str(FIXTURES / "boundary.vortex"), edition=EDITION)

    # Incompressible IDs force payload reads beyond the initial footer window.
    rng = random.Random(12)
    gate = pa.table({
        "id": pa.array([rng.getrandbits(64) for _ in range(90_000)], type=pa.uint64()),
        "status": pa.array([500] * 90_000, type=pa.uint16()),
    })
    vortex.io.write(gate, str(FIXTURES / "gated.vortex"), edition=EDITION)
    checksums = {}
    for path in sorted(FIXTURES.glob("*.vortex")):
        checksums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    (FIXTURES / "checksums.json").write_text(json.dumps(checksums, indent=2) + "\n")


def verify(path):
    array = vortex.open(path).scan().read_all().to_arrow_array()
    assert array.to_pylist() == [{"id": 2}, {"id": 4}]
    assert array.type.field("id") == SCHEMA.field("id")
    print("Python verified projected IDs 2 and 4 and required uint64 schema")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify")
    args = parser.parse_args()
    if args.verify:
        verify(args.verify)
    else:
        generate()
