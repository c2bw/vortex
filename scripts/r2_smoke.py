#!/usr/bin/env python3
"""Verify the disposable R2 campaign or run the loopback Moto campaign."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import uuid

REQUIRED = (
    "VORTEX_R2_ACCOUNT", "VORTEX_R2_BUCKET", "VORTEX_R2_TEST_PREFIX",
    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
)
OBJECTS = (
    "events.vortex", "e7/events.vortex", "multipart.vortex",
    "single-put.vortex", "same-length.vortex",
)


def write_report(output, report):
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n")


def live(output):
    if any(not os.environ.get(name) for name in REQUIRED):
        reason = "missing live R2 credentials or dedicated prefix"
        write_report(output, {"status": "unverified", "provider": "r2", "reason": reason})
        print(f"J2/O UNVERIFIED ({reason})")
        return 2

    import boto3
    from botocore.exceptions import BotoCoreError, ClientError
    from provider_verify import (
        assert_absent, cleanup, parts_count, read_download, sha256_file,
        verify_e7, verify_multipart, verify_smoke,
    )

    account = os.environ["VORTEX_R2_ACCOUNT"]
    bucket = os.environ["VORTEX_R2_BUCKET"]
    prefix = os.environ["VORTEX_R2_TEST_PREFIX"].strip("/")
    if not re.fullmatch(r"[a-f0-9]{32}", account):
        raise SystemExit("VORTEX_R2_ACCOUNT must be a lowercase hexadecimal account ID")
    if not prefix or any(part in {"", ".", ".."} for part in prefix.split("/")):
        raise SystemExit("VORTEX_R2_TEST_PREFIX must designate a test-owned prefix")

    run_prefix = f"{prefix}/{uuid.uuid4()}"
    keys = {f"{run_prefix}/{name}" for name in OBJECTS}
    client = boto3.client(
        "s3", endpoint_url=f"https://{account}.r2.cloudflarestorage.com", region_name="auto",
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
    )

    # Check every key before allowing either the tests or the cleanup to mutate it.
    for key in sorted(keys):
        try:
            assert_absent(client, bucket, key)
        except (BotoCoreError, RuntimeError):
            write_report(output, {"status": "unresolved", "provider": "r2", "reason": "preflight failed"})
            print("J2/O UNRESOLVED (could not verify that each dedicated key is fresh)")
            return 1

    report = {"provider": "r2", "status": "fail"}
    try:
        with tempfile.TemporaryDirectory(prefix="vortex-r2-") as directory:
            environment = dict(
                os.environ, VORTEX_R2_TEST_KEY=f"{run_prefix}/events.vortex",
                VORTEX_R2_RUN_PREFIX=run_prefix, VORTEX_PROVIDER_SIGNALS=directory,
            )
            subprocess.run(
                ["mix", "test", "--only", "r2", "--warnings-as-errors"], env=environment, check=True,
            )
            large = json.loads((Path(directory) / "r2-large.json").read_text())
            single = json.loads((Path(directory) / "r2-single.json").read_text())
            multipart = large["multipart"]
            part_count, part_count_source = parts_count(client, bucket, multipart["key"])
            assert part_count >= 2
            etag = client.head_object(Bucket=bucket, Key=f"{run_prefix}/single-put.vortex")["ETag"].strip('"')
            assert "-" not in etag
            smoke = read_download(client, bucket, f"{run_prefix}/events.vortex", verify_smoke)
            e7 = read_download(client, bucket, large["e7"]["key"], verify_e7)
            assert all(large["e7"][field] == value for field, value in e7.items())
            payload = read_download(
                client, bucket, multipart["key"], lambda array: verify_multipart(array, multipart["payload_digest"]),
            )
            report.update(
                status="pass", e7=large["e7"], single_put=single,
                multipart=dict(multipart, parts=part_count, part_count_source=part_count_source),
                python={"smoke": smoke, "e7": e7, "multipart": payload},
                cancellation="request cancelled at native first-poll barrier before provider I/O",
                injected_faults="real part-2 interruption and ambiguous completion exercised on Moto",
                source_sha=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                tracked_diff_sha256=hashlib.sha256(subprocess.check_output(["git", "diff", "--binary", "HEAD"])).hexdigest(),
                library_sha256=sha256_file("priv/native/vortex_nif.so"),
            )
    except (AssertionError, BotoCoreError, ClientError, RuntimeError, subprocess.SubprocessError, OSError) as exc:
        report["reason"] = f"R2 verification failed ({type(exc).__name__})"
    finally:
        try:
            report["cleanup"] = cleanup(client, bucket, keys, run_prefix + "/")
            if report["cleanup"]["required_abort"]:
                report["status"] = "fail"
                report["reason"] = "test-owned multipart uploads required intervention"
        except (ClientError, BotoCoreError, RuntimeError):
            report["status"] = "unresolved"
            report["reason"] = "could not verify removal of all owned objects and uploads"
            report["cleanup_keys"] = sorted(keys)
        write_report(output, report)

    print(f"J2/O {report['status'].upper()} (report: {output})")
    return 0 if report["status"] == "pass" else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--offline", action="store_true")
    mode.add_argument("--live", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.offline:
        command = [sys.executable, str(Path(__file__).with_name("s3_emulator.py"))]
        if args.output:
            command += ["--output", str(args.output)]
        return subprocess.run(command, check=False).returncode
    return live(args.output or Path("bench/results/provider-r2.json"))


if __name__ == "__main__":
    sys.exit(main())
