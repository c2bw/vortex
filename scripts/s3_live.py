#!/usr/bin/env python3
"""Check the library against a real S3-compatible server, in a new folder of one bucket.

Reads VORTEX_S3_ENDPOINT, VORTEX_S3_BUCKET, VORTEX_S3_REGION, AWS_ACCESS_KEY_ID and
AWS_SECRET_ACCESS_KEY. Deletes the files it wrote, also when a check fails.
"""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

import boto3
from botocore.config import Config
from provider_verify import read_download

REQUIRED = (
    "VORTEX_S3_ENDPOINT", "VORTEX_S3_BUCKET", "VORTEX_S3_REGION",
    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
)


def report(name, passed, note=""):
    print(f"{'ok  ' if passed else 'FAIL'} {name} {note}".rstrip(), flush=True)
    return passed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--any-secret", action="store_true", help="the server accepts any secret key")
    args = parser.parse_args()
    missing = [name for name in REQUIRED if not os.environ.get(name)]
    if missing:
        sys.exit(f"Set {', '.join(missing)}")

    bucket = os.environ["VORTEX_S3_BUCKET"]
    prefix = f"vortex-test-{uuid.uuid4().hex}/"
    client = boto3.client(
        "s3", endpoint_url=os.environ["VORTEX_S3_ENDPOINT"], region_name=os.environ["VORTEX_S3_REGION"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=10, read_timeout=30),
    )

    def keys():
        pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        found = [item["Key"] for page in pages for item in page.get("Contents", [])]
        assert all(key.startswith(prefix) for key in found)
        return found

    def uploads():
        found = client.list_multipart_uploads(Bucket=bucket, Prefix=prefix).get("Uploads", [])
        return [upload for upload in found if upload["Key"].startswith(prefix)]

    def abort(upload):
        client.abort_multipart_upload(Bucket=bucket, Key=upload["Key"], UploadId=upload["UploadId"])

    if keys():
        sys.exit("The new test folder is not empty")
    print(f"Testing in {prefix}", flush=True)
    passed = False
    try:
        with tempfile.TemporaryDirectory(prefix="vortex-s3-") as directory:
            total = Path(directory) / "total"
            environment = dict(
                os.environ, VORTEX_S3_PREFIX=prefix, VORTEX_S3_TOTAL=str(total),
                VORTEX_S3_ANY_SECRET=str(args.any_secret).lower(),
            )
            environment.setdefault("MIX_ENV", "prod")
            script = str(Path(__file__).with_name("s3_live.exs"))
            passed = subprocess.run(
                ["mix", "run", "--no-compile", script], env=environment, timeout=600,
            ).returncode == 0

            # An open upload shows whether the server lists them, so that none means none.
            opened = client.create_multipart_upload(Bucket=bucket, Key=prefix + "open.vortex")
            listed = [upload["Key"] for upload in uploads()]
            abort({"Key": prefix + "open.vortex", "UploadId": opened["UploadId"]})
            if prefix + "open.vortex" in listed:
                listed.remove(prefix + "open.vortex")
                passed &= report("no unfinished uploads remain", not listed, " ".join(listed))
            else:
                print("skip unfinished uploads: the server does not list them")

            if total.exists():
                actual = read_download(
                    client, bucket, prefix + "parts.vortex", lambda array: sum(array.field("v").to_pylist()),
                )
                passed &= report("Python reads the same values", actual == int(total.read_text()))
            else:
                passed = report("Python reads the same values", False, "nothing was written")
    finally:
        found = keys()
        for key in found:
            client.delete_object(Bucket=bucket, Key=key)
        for upload in uploads():
            abort(upload)
        clean = not keys() and not uploads()
        report("cleanup", clean, f"deleted {len(found)} files" if clean else f"files remain in {prefix}")
    return 0 if passed and clean else 1


if __name__ == "__main__":
    sys.exit(main())
