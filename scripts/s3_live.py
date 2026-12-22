#!/usr/bin/env python3
"""Check the library against a real S3-compatible server, in a new folder of one bucket.

Reads VORTEX_S3_ENDPOINT, VORTEX_S3_BUCKET, VORTEX_S3_REGION, AWS_ACCESS_KEY_ID,
AWS_SECRET_ACCESS_KEY and, if set, AWS_SESSION_TOKEN. Takes a few minutes, stores up to 300 MB
in about 1,200 files and sends about 5,000 requests. Every file is in a new folder,
`vortex-test-` and a random name, and is deleted at the end, also when a check fails. Nothing
else in the bucket is read or changed. For example, on Amazon S3 and Cloudflare R2:

    VORTEX_S3_ENDPOINT=https://s3.eu-central-1.amazonaws.com VORTEX_S3_REGION=eu-central-1
    VORTEX_S3_ENDPOINT=https://ACCOUNT.r2.cloudflarestorage.com VORTEX_S3_REGION=auto

--output writes the results and how the server differs, without its address or bucket.
"""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from provider_verify import read_download, sha256_file

ROOT = Path(__file__).resolve().parents[1]
# Keys that this library did not make up: 0.1.0 and 0.1.1 stored `old 100%.vortex` and the
# partition `a:b` as the next two, and nobody but listing can use the last two.
FOREIGN = (
    "old 100%25.vortex", "k=a%3Ab/old.vortex", "plus+and space.vortex", "e\u0301 🎉.vortex",
    "a//b.vortex", "folder/",
)

REQUIRED = (
    "VORTEX_S3_ENDPOINT", "VORTEX_S3_BUCKET", "VORTEX_S3_REGION",
    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
)


def report(name, passed, note=""):
    print(f"{'ok  ' if passed else 'FAIL'} {name} {note}".rstrip(), flush=True)
    return passed


def differences(client, bucket, prefix):
    """What servers do in different ways, for the record."""
    key = prefix + "differences"
    head = client.put_object(Bucket=bucket, Key=key, Body=b"x")["ResponseMetadata"]["HTTPHeaders"]

    def refused(**condition):
        try:
            client.put_object(Bucket=bucket, Key=key, Body=b"y", **condition)
            return "ignored"
        except ClientError as error:
            return f'{error.response["ResponseMetadata"]["HTTPStatusCode"]} {error.response["Error"]["Code"]}'

    page = client.list_objects_v2(Bucket=bucket, Prefix=key, EncodingType="url")
    return {
        "server": head.get("server"),
        "etag": "strong" if head.get("etag", "").startswith('"') else head.get("etag"),
        "versions": "x-amz-version-id" in head,
        "create_only_conflict": refused(IfNoneMatch="*"),
        "encodes_listed_keys": page.get("EncodingType") == "url",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--any-secret", action="store_true", help="the server accepts any secret key")
    parser.add_argument("--provider", default="unnamed", help="a name for the report")
    parser.add_argument("--output", type=Path, help="where to write the report")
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
    passed = clean = False
    checks, noted = [], {}
    try:
        noted = differences(client, bucket, prefix)
        print("The server:", json.dumps(noted), flush=True)
        fixture = (ROOT / "test/fixtures/reference.vortex").read_bytes()
        for name in FOREIGN:
            client.put_object(
                Bucket=bucket, Key=prefix + "foreign/" + name, Body=b"" if name.endswith("/") else fixture,
            )
        with tempfile.TemporaryDirectory(prefix="vortex-s3-") as directory:
            total = Path(directory) / "total"
            results = Path(directory) / "results"
            foreign = Path(directory) / "foreign"
            # As boto3 lists them, since servers that store files merge the slashes of `a//b`.
            listed = [key for key in keys() if key.startswith(prefix + "foreign/")]
            assert len(listed) == len(FOREIGN)
            foreign.write_text("\n".join(listed))
            noted["keeps_repeated_slashes"] = prefix + "foreign/a//b.vortex" in listed
            environment = dict(
                os.environ, VORTEX_S3_PREFIX=prefix, VORTEX_S3_TOTAL=str(total),
                VORTEX_S3_RESULTS=str(results), VORTEX_S3_FOREIGN=str(foreign),
                VORTEX_S3_ANY_SECRET=str(args.any_secret).lower(),
            )
            environment.setdefault("MIX_ENV", "prod")
            script = str(Path(__file__).with_name("s3_live.exs"))
            passed = subprocess.run(
                ["mix", "run", "--no-compile", script], env=environment, timeout=1800,
            ).returncode == 0

            checks = [line.split("\t") for line in results.read_text().splitlines()] if results.exists() else []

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
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps({
                "status": "pass" if passed and clean else "fail", "provider": args.provider,
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "source_sha": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=ROOT).strip(),
                "library_sha256": sha256_file(ROOT / "priv/native/vortex_nif.so"),
                "server": noted, "clean": clean,
                "checks": [{"state": state, "name": name, "note": note} for state, name, note in checks],
            }, indent=2) + "\n")
    return 0 if passed and clean else 1


if __name__ == "__main__":
    sys.exit(main())
