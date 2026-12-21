"""Independent Python Vortex checks and exact-key cleanup for provider rehearsals."""

from contextlib import closing
import hashlib
from pathlib import Path
import struct
import tempfile

from botocore.exceptions import BotoCoreError, ClientError
import pyarrow as pa
import pyarrow.compute as pc
import vortex


def sha256_file(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_download(client, bucket, key, verify):
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory) / "download.vortex")
        client.download_file(bucket, key, path)
        array = vortex.open(path).scan().read_all().to_arrow_array()
        if isinstance(array, pa.ChunkedArray):
            array = array.combine_chunks()
        return verify(array)


def verify_smoke(array):
    assert array.to_pylist() == [
        {"id": 1, "value": "a"}, {"id": 2, "value": "b"}, {"id": 3, "value": "c"},
    ]
    return {"rows": 3}


def verify_e7(array):
    assert len(array) == 1_000_003
    ids = pc.filter(array.field("id"), array.field("failed")).to_pylist()
    durations = pc.filter(array.field("duration_ms"), array.field("failed")).to_pylist()
    expected_ids = range(0, 1_000_001, 100)
    expected_durations = [i * 7 % 600 for i in expected_ids]
    assert ids == list(expected_ids) and durations == expected_durations
    digest = hashlib.sha256()
    for row_id, duration in zip(ids, durations, strict=True):
        digest.update(struct.pack("<QI", row_id, duration))
    return {
        "count": len(ids), "first": ids[0], "last": ids[-1],
        "duration_sum": sum(durations), "digest": digest.hexdigest(),
    }


def verify_multipart(array, expected_digest):
    payload = array.field("payload")
    assert len(payload) == 96
    digest = hashlib.sha256()
    for row in payload:
        data = row.as_py()
        assert len(data) == 128 * 1024
        digest.update(data)
    assert digest.hexdigest() == expected_digest
    return {"rows": len(payload), "payload_digest": digest.hexdigest()}


def assert_absent(client, bucket, key):
    try:
        client.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return
        raise RuntimeError("object absence could not be verified") from None
    raise RuntimeError(f"provider still has test-owned object {key!r}")


def owned_uploads(client, bucket, keys, prefix):
    pages = client.get_paginator("list_multipart_uploads").paginate(Bucket=bucket, Prefix=prefix)
    return [
        (upload["Key"], upload["UploadId"])
        for page in pages
        for upload in page.get("Uploads", [])
        if upload["Key"] in keys
    ]


def cleanup(client, bucket, keys, prefix=""):
    errors = []
    leftovers = []
    try:
        leftovers = owned_uploads(client, bucket, keys, prefix)
        for key, upload_id in leftovers:
            client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        if owned_uploads(client, bucket, keys, prefix):
            errors.append("multipart uploads remain after cleanup")
    except (BotoCoreError, ClientError):
        errors.append("could not list or abort multipart uploads")

    for key in sorted(keys):
        try:
            client.delete_object(Bucket=bucket, Key=key)
            assert_absent(client, bucket, key)
        except (BotoCoreError, ClientError, RuntimeError):
            errors.append("could not verify deletion of an owned object")

    if errors:
        raise RuntimeError(", ".join(dict.fromkeys(errors)))
    return {"verified_absent": sorted(keys), "multipart_pending": 0, "required_abort": len(leftovers)}


def parts_count(client, bucket, key):
    reply = client.get_object(Bucket=bucket, Key=key, PartNumber=1)
    with closing(reply["Body"]):
        count = reply.get("PartsCount")
        if count is not None:
            return count, "GET PartNumber"
    # S3-compatible multipart ETags carry a part count suffix. Use it when the
    # provider omits x-amz-mp-parts-count in the ranged part response.
    etag = client.head_object(Bucket=bucket, Key=key)["ETag"].strip('"')
    _, separator, count = etag.rpartition("-")
    if separator and count.isdecimal():
        return int(count), "multipart ETag suffix"
    raise RuntimeError("provider returned no multipart part-count evidence")
