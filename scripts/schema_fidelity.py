"""Arrow-origin cases for the schema fidelity matrix.

produce DIR: writes one single-column IPC stream per case (DIR/<case>.arrows).
verify DIR:  reads DIR/<case>.back.arrows written by Vortex and prints, per case, the Arrow
             type it came back as and whether every value (by repr, so signed zero and NaN
             count) survived. Cases without a back file are reported as missing.
"""

import json
import os
import sys
import uuid
from decimal import Decimal

import pyarrow as pa


def cases():
    meta_field = pa.field("x", pa.int32(), metadata={"unit": "ms"})
    yield "null", pa.field("x", pa.null()), [None, None]
    yield "bool", pa.field("x", pa.bool_()), [True, None, False]
    yield "int32", pa.field("x", pa.int32()), [1, None, -5]
    yield "uint64_max", pa.field("x", pa.uint64()), [0, 2**64 - 1]
    yield "float64_specials", pa.field("x", pa.float64()), [-0.0, float("nan"), float("inf"), None]
    yield "utf8", pa.field("x", pa.utf8()), ["a", None, "", "ü\x00"]
    yield "large_utf8", pa.field("x", pa.large_utf8()), ["x", None]
    yield "utf8_view", pa.field("x", pa.string_view()), ["v", None]
    yield "binary", pa.field("x", pa.binary()), [b"\x00\xff", None]
    yield "large_binary", pa.field("x", pa.large_binary()), [b"z"]
    yield "fixed_binary_4", pa.field("x", pa.binary(4)), [b"abcd", None]
    yield "decimal128", pa.field("x", pa.decimal128(38, 10)), [Decimal("1.5"), None]
    yield "decimal256", pa.field("x", pa.decimal256(60, 5)), [
        Decimal("123456789012345678901234567890.12345"),
        Decimal("-1.00000"),
    ]
    yield "timestamp_us_tz", pa.field("x", pa.timestamp("us", tz="America/New_York")), [0, 1_700_000_000_000_000, None]
    yield "timestamp_ns", pa.field("x", pa.timestamp("ns")), [0, 5_000]
    yield "date32", pa.field("x", pa.date32()), [19000, None]
    yield "date64", pa.field("x", pa.date64()), [86_400_000]
    yield "time32_s", pa.field("x", pa.time32("s")), [59]
    yield "time64_ns", pa.field("x", pa.time64("ns")), [1_000]
    yield "duration_ms", pa.field("x", pa.duration("ms")), [-5, None]
    yield "list", pa.field("x", pa.list_(pa.int32())), [[1, None], None, []]
    yield "list_element_name", pa.field("x", pa.list_(pa.field("element", pa.int32()))), [[1]]
    yield "large_list", pa.field("x", pa.large_list(pa.int32())), [[1], None]
    yield "fixed_size_list", pa.field("x", pa.list_(pa.float32(), 2)), [[1.0, -0.0], None]
    yield "struct_nested", pa.field("x", pa.struct([("a", pa.int8()), ("b", pa.struct([("c", pa.utf8())]))])), [
        {"a": 1, "b": {"c": "x"}},
        None,
    ]
    yield "map", pa.field("x", pa.map_(pa.utf8(), pa.int32())), [[("k", 1)], None]
    yield "dictionary", pa.field("x", pa.dictionary(pa.int32(), pa.utf8())), ["a", "b", "a", None]
    yield "uuid", pa.field("x", pa.uuid()), [uuid.UUID(int=7).bytes, None]
    yield "field_metadata", meta_field, [1, 2]
    yield "non_nullable", pa.field("x", pa.int32(), nullable=False), [1, 2]


def produce(directory):
    names = []
    for name, field, values in cases():
        array = pa.array(values, type=field.type)
        table = pa.Table.from_arrays([array], schema=pa.schema([field]))
        with pa.ipc.new_stream(os.path.join(directory, f"{name}.arrows"), table.schema) as writer:
            writer.write_table(table)
        names.append(name)
    print(json.dumps(names))


def verify(directory):
    result = {}
    for name, field, values in cases():
        path = os.path.join(directory, f"{name}.back.arrows")
        if not os.path.exists(path):
            result[name] = None
            continue
        back = pa.ipc.open_stream(open(path, "rb").read()).read_all()
        try:
            original = pa.array(values, type=field.type).to_pylist()
            same = repr(back.column(0).to_pylist()) == repr(original)
        except Exception as error:  # a value Python cannot represent
            same = f"error: {type(error).__name__}"
        result[name] = {
            "type": str(back.schema.field(0).type),
            "nullable": back.schema.field(0).nullable,
            "values": same,
        }
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    {"produce": produce, "verify": verify}[sys.argv[1]](sys.argv[2])
