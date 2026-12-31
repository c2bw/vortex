#!/usr/bin/env python3
"""Run the S3 integration suite with faults against a disposable Moto server."""

import argparse
from collections import Counter
import hashlib
import hmac
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import parse_qs, quote, unquote

import boto3
from moto.moto_server.werkzeug_app import DomainDispatcherApplication, create_backend_app
from werkzeug.serving import WSGIRequestHandler, make_server
from provider_verify import cleanup, read_download, sha256_file, verify_e7, verify_multipart, verify_smoke


SECRETS = {"test": "test", "cred-a": "secret-a", "cred-b": "secret-b"}


def signature_error(env, path):
    """Checks the signature of a request without a query, which Moto does not. Returns an error code."""
    fields = dict(
        field.strip().split("=", 1)
        for field in env.get("HTTP_AUTHORIZATION", "").removeprefix("AWS4-HMAC-SHA256 ").split(",")
        if "=" in field
    )
    key_id, *scope = fields.get("Credential", "").split("/")
    if key_id not in SECRETS:
        return "InvalidAccessKeyId"
    names = fields["SignedHeaders"].split(";")
    headers = "".join(
        f"{name}:{env.get('HTTP_' + name.upper().replace('-', '_'), env.get(name.upper().replace('-', '_'), ''))}\n"
        for name in names
    )
    canonical = "\n".join((
        env["REQUEST_METHOD"], quote(path, safe="/-._~"), "", headers, ";".join(names),
        env.get("HTTP_X_AMZ_CONTENT_SHA256", ""),
    ))
    text = "\n".join((
        "AWS4-HMAC-SHA256", env["HTTP_X_AMZ_DATE"], "/".join(scope),
        hashlib.sha256(canonical.encode()).hexdigest(),
    ))
    key = ("AWS4" + SECRETS[key_id]).encode()
    for part in (*scope, text):
        key = hmac.digest(key, part.encode(), "sha256")
    return None if hmac.compare_digest(key.hex(), fields["Signature"]) else "SignatureDoesNotMatch"


class MultipartFaults:
    def __init__(self, app, signals):
        self.app = app
        self.signals = signals
        self.lock = threading.Lock()
        self.commit_lock = threading.Lock()
        self.head_failures = set()
        self.part_waiters = {}
        self.completions = []
        self.parts = []
        self.range_gets = []
        self.expired_rejects = 0
        self.single_puts = Counter()
        self.creates = Counter()
        self.aborts = Counter()
        self.deletes = Counter()
        self.bulk_deletes = 0
        self.part_sizes = {}

    @staticmethod
    def reply(start_response, status, code):
        body = f"<Error><Code>{code}</Code></Error>".encode()
        start_response(status, [("Content-Type", "application/xml"), ("Content-Length", str(len(body)))])
        return [body]

    def __call__(self, env, start_response):
        method = env["REQUEST_METHOD"]
        path = env["PATH_INFO"].encode("latin-1").decode("utf-8")
        query = parse_qs(env["QUERY_STRING"])
        auth = env.get("HTTP_AUTHORIZATION", "")
        token = env.get("HTTP_X_AMZ_SECURITY_TOKEN", "")
        if "Credential=expired/" in auth or token == "expired-token":
            with self.lock:
                self.expired_rejects += 1
            if method == "HEAD":
                start_response("403 Forbidden", [("Content-Length", "0")])
                return [b""]
            return self.reply(start_response, "400 Bad Request", "ExpiredToken")
        if method == "GET" and path.endswith("/mid-expire.vortex"):
            with self.lock:
                self.expired_rejects += 1
            return self.reply(start_response, "400 Bad Request", "ExpiredToken")
        if method == "GET" and env.get("HTTP_RANGE"):
            with self.lock:
                self.range_gets.append((path, env.get("HTTP_RANGE"), auth.split("Credential=")[-1].split("/")[0]))
        upload = "uploadId" in query
        if path.startswith("/vortex-integration/"):
            with self.lock:
                if method == "PUT" and not upload:
                    self.single_puts[path] += 1
                elif method == "POST" and "uploads" in parse_qs(env["QUERY_STRING"], keep_blank_values=True):
                    self.creates[path] += 1

        if method == "POST" and "delete" in parse_qs(env["QUERY_STRING"], keep_blank_values=True):
            with self.lock:
                self.bulk_deletes += 1
        if method == "DELETE" and not upload:
            with self.lock:
                self.deletes[path] += 1
                first = self.deletes[path] == 1
            if error := signature_error(env, path):
                return self.reply(start_response, "403 Forbidden", error)
            if path.endswith("/denied-delete.vortex") and first:
                return self.reply(start_response, "403 Forbidden", "AccessDenied")
            if path.endswith("/busy-delete.vortex") and first:
                return self.reply(start_response, "409 Conflict", "OperationAborted")
            if path.endswith("/strict-delete.vortex"):
                # Some servers do not confirm the deletion of an absent object.
                return self.reply(start_response, "404 Not Found", "NoSuchKey")
            if path.endswith("/slow-delete.vortex") and first:
                time.sleep(1)

        if (
            method == "GET" and env.get("HTTP_RANGE")
            and path.endswith("/cancel-read.vortex")
            and (self.signals / "cancel-read.armed").exists()
        ):
            (self.signals / "cancel-read.reached").touch()
            time.sleep(2)
            return self.reply(start_response, "503 Service Unavailable", "SlowDown")

        if upload and method == "PUT":
            with self.lock:
                part_number = int(query["partNumber"][0])
                self.parts.append((path, part_number))
                self.part_sizes.setdefault(path, {})[part_number] = int(env["CONTENT_LENGTH"])
            if path.endswith("/failed-part.vortex") and query["partNumber"] == ["2"]:
                return self.reply(start_response, "500 Internal Server Error", "InternalError")
            part_two = path.endswith(("/slow-part-2.vortex", "/owner-exit-part-2.vortex")) and part_number == 2
            if part_two or path.endswith(("/slow-part.vortex", "/owner-exit.vortex")):
                with self.lock:
                    abort = self.part_waiters.setdefault(path, threading.Event())
                if part_two:
                    (self.signals / Path(path).stem).touch()
                if abort.wait(15 if part_two else 5):
                    return self.reply(start_response, "404 Not Found", "NoSuchUpload")
                return self.reply(start_response, "500 Internal Server Error", "AbortNotObserved")

        if upload and method == "DELETE":
            with self.lock:
                self.aborts[path] += 1
                if path in self.part_waiters:
                    self.part_waiters[path].set()

        if upload and method == "POST":
            condition = env.get("HTTP_IF_NONE_MATCH")
            signed = env.get("HTTP_AUTHORIZATION", "").split("SignedHeaders=")[-1].split(",")[0].split(";")
            with self.lock:
                self.completions.append((path, condition, "if-none-match" in signed))

            if path.endswith("/embedded-error.vortex"):
                return self.reply(start_response, "200 OK", "InvalidPart")

            if path.endswith(("/lost-completion.vortex", "/lost-and-unavailable.vortex", "/slow-completion.vortex")):
                # The origin commits, then a proxy substitutes an ambiguous response.
                def confirm_origin(status, _headers, *_):
                    if not status.startswith("200"):
                        raise AssertionError("emulator did not commit the fault-test upload")

                response = self.app(env, confirm_origin)
                try:
                    b"".join(response)
                finally:
                    if hasattr(response, "close"):
                        response.close()

                if path.endswith("/lost-and-unavailable.vortex"):
                    with self.lock:
                        self.head_failures.add(path)
                if path.endswith("/slow-completion.vortex"):
                    time.sleep(0.75)
                return self.reply(start_response, "500 Internal Server Error", "InternalError")

        if method == "HEAD":
            with self.lock:
                if path in self.head_failures:
                    self.head_failures.remove(path)
                    return self.reply(start_response, "500 Internal Server Error", "InternalError")

        if env.get("HTTP_IF_NONE_MATCH") and method in ("PUT", "POST"):
            # S3 checks the condition and commits in one step. Moto does not, so two concurrent
            # create-only requests could both succeed.
            with self.commit_lock:
                return self.app(env, start_response)

        return self.app(env, start_response)


class QuietHandler(WSGIRequestHandler):
    def log_request(self, *args, **kwargs):
        pass


def run_campaign(signals, output):
    faults = MultipartFaults(DomainDispatcherApplication(create_backend_app), signals)
    server = make_server("127.0.0.1", 0, faults, threaded=True, request_handler=QuietHandler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        _, port = server.server_address
        endpoint = f"http://127.0.0.1:{port}"
        bucket = "vortex-integration"
        s3 = boto3.client(
            "s3", endpoint_url=endpoint, region_name="us-east-1",
            aws_access_key_id="test", aws_secret_access_key="test",
        )
        s3.create_bucket(Bucket=bucket)
        s3.create_bucket(Bucket="vortex-versioned")
        s3.put_bucket_versioning(Bucket="vortex-versioned", VersioningConfiguration={"Status": "Enabled"})
        env = dict(
            os.environ, VORTEX_S3_ENDPOINT=endpoint, VORTEX_S3_BUCKET=bucket,
            VORTEX_PROVIDER_SIGNALS=str(signals),
        )
        subprocess.run(["mix", "test", "--only", "s3", "--warnings-as-errors"], env=env, check=True)

        # The library deletes one key per request, and a versioned bucket keeps what was deleted.
        assert faults.bulk_deletes == 0
        assert faults.deletes[f"/{bucket}/delete/runs/run_id=abc/a b+c.vortex"] == 2
        assert faults.deletes[f"/{bucket}/"] == faults.deletes[f"/{bucket}"] == 0
        versions = s3.list_object_versions(Bucket="vortex-versioned")
        assert len(versions["Versions"]) == len(versions["DeleteMarkers"]) == 1

        # Only the disposable test bucket is enumerated.
        deadline = time.monotonic() + 5
        while s3.list_multipart_uploads(Bucket=bucket).get("Uploads"):
            if time.monotonic() >= deadline:
                raise RuntimeError("incomplete multipart uploads remain after the test drain")
            time.sleep(0.05)
        race = [request for request in faults.completions if request[0].endswith("/race.vortex")]
        assert [condition for _, condition, signed in race if signed] == ["*", "*"]
        assert [condition for _, condition, signed in race if not signed] == [None]
        assert any(part == 2 and "large space" in path for path, part in faults.parts)
        failed = {part for path, part in faults.parts if path.endswith("/failed-part.vortex")}
        assert 2 in failed and failed <= {1, 2}
        assert not any(path.endswith("/failed-part.vortex") for path, _, _ in faults.completions)
        assert not any(path.endswith(("/slow-part.vortex", "/owner-exit.vortex")) for path, _, _ in faults.completions)
        assert faults.expired_rejects >= 3, f"expected expired token rejections, got {faults.expired_rejects}"
        creds = {cred for _, _, cred in faults.range_gets}
        assert {"cred-a", "cred-b"}.issubset(creds), f"expected isolated credentials in range gets, got {creds}"
        print(f"Verified signed conditional completion, zero pending uploads, {len(faults.range_gets)} range gets, {faults.expired_rejects} expired-token rejections")

        key_base = f"/{bucket}/"
        assert faults.single_puts[key_base + "test/single-put-race.vortex"] == 2
        assert faults.creates[key_base + "test/single-put-race.vortex"] == 0
        assert faults.creates[key_base + "test/events.vortex"] == 0
        assert (signals / "cancel-read.reached").is_file()
        multipart = json.loads((signals / "multipart.json").read_text())
        [multipart_path] = [path for path in faults.part_sizes if unquote(path) == key_base + multipart["key"]]
        multipart["provider_key"] = multipart_path.removeprefix(key_base)
        assert faults.part_sizes[multipart_path][1] == 5 * 1024 * 1024
        assert sorted(faults.part_sizes[multipart_path]) == [1, 2, 3]
        for name in ("slow-part-2", "owner-exit-part-2"):
            path = key_base + f"multipart/{name}.vortex"
            assert faults.part_sizes[path][1] == 5 * 1024 * 1024
            assert sorted(faults.part_sizes[path]) == [1, 2]
            assert faults.aborts[path] == 1
            assert all(p != path for p, *_ in faults.completions)

        e7 = json.loads((signals / "e7.json").read_text())
        python_e7 = read_download(s3, bucket, "e7/events.vortex", verify_e7)
        assert all(e7[field] == value for field, value in python_e7.items())
        python_smoke = read_download(s3, bucket, "test/events.vortex", verify_smoke)
        python_multipart = read_download(
            s3, bucket, multipart["provider_key"], lambda array: verify_multipart(array, multipart["payload_digest"]),
        )
        keys = {
            path.removeprefix(key_base)
            for path in faults.single_puts.keys() | faults.creates.keys()
            if path.startswith(key_base)
        }
        verified_cleanup = cleanup(s3, bucket, keys)
        assert verified_cleanup["required_abort"] == 0
        remaining = s3.list_objects_v2(Bucket=bucket)
        assert remaining.get("KeyCount") == 0, "untracked object in the disposable Moto bucket"

        # Keeps the script for real servers working. Moto does not check secret keys.
        s3.create_bucket(Bucket="vortex-live")
        subprocess.run(
            [sys.executable, str(Path(__file__).with_name("s3_live.py")), "--any-secret"],
            env=dict(
                os.environ, MIX_ENV="test", VORTEX_S3_ENDPOINT=endpoint, VORTEX_S3_BUCKET="vortex-live",
                VORTEX_S3_REGION="us-east-1", AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
            ),
            check=True,
        )

        report = {
            "status": "pass", "provider": "moto", "live_r2": "unverified",
            "source_sha": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
            "tracked_diff_sha256": hashlib.sha256(subprocess.check_output(["git", "diff", "--binary", "HEAD"])).hexdigest(),
            "library_sha256": sha256_file("priv/native/vortex_nif.so"),
            "single_puts": dict(faults.single_puts), "multipart_creates": dict(faults.creates),
            "parts_by_path": faults.part_sizes, "completions": faults.completions,
            "multipart_aborts": dict(faults.aborts),
            "range_gets_by_path": dict(Counter(path for path, _, _ in faults.range_gets)),
            "expired_token_rejections": faults.expired_rejects,
            "e7": e7, "multipart": multipart,
            "python": {"smoke": python_smoke, "e7": python_e7, "multipart": python_multipart},
            "cleanup": verified_cleanup,
        }
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + "\n")
        print(f"Python verified smoke, E7 and multipart downloads. Verified exact-key cleanup. Wrote {output}")
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def main(output):
    with tempfile.TemporaryDirectory(prefix="vortex-moto-") as directory:
        run_campaign(Path(directory), output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("bench/results/provider-offline-linux-x86_64.json"))
    main(parser.parse_args().output)
