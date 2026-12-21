"""Assemble the private rehearsals or test the same merged package on a native runner."""
import argparse
import functools
import hashlib
import http.server
import json
from pathlib import Path
import shutil
import tempfile
import threading

import private_rehearsal as r

PACKAGE = f"vortex-{r.VERSION}-private.tar"


def assemble(inputs, output):
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    roots = [inputs / ("private-candidate-" + target) for target in r.TARGET_ASSETS]
    revision = r.run(["git", "rev-parse", "HEAD"], r.ROOT, capture=True).stdout.strip()
    with tempfile.TemporaryDirectory() as tmp:
        staged = Path(tmp) / "staged"
        r.extract_package(roots[0] / PACKAGE, staged)
        mirror = output / "prebuilt"
        mirror.mkdir(parents=True)
        records = r.merge_receipts(roots, mirror, r.source_inputs(staged), revision,
                                   hashlib.sha256(b"").hexdigest(), None)
        if set(records) != set(r.TARGET_ASSETS):
            raise ValueError("Incomplete target set")
        lines = [
            f'  {json.dumps(item["archive"])} => "sha256:{item["archive_sha256"]}"'
            for _, item in sorted(records.items())
        ]
        manifest = output / r.CHECKSUM
        manifest.write_text("%{\n" + ",\n".join(lines) + "\n}\n")
        shutil.copyfile(manifest, staged / r.CHECKSUM)
        package = output / PACKAGE
        r.run(["mix", "hex.build", "--output", str(package)], staged)
        paths = [package, manifest, *sorted(mirror.iterdir())]
        sums = [f"{r.digest(p)}  {p.relative_to(output)}" for p in paths]
        (output / "SHA256SUMS").write_text("\n".join(sums) + "\n")
        r.write_provenance(output, list(records.values()), sums)


def verify(bundle):
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    for line in (bundle / "SHA256SUMS").read_text().splitlines():
        expected, name = line.split("  ", 1)
        if r.digest(bundle / name) != expected:
            raise ValueError(name)
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        r.extract_package(bundle / PACKAGE, work / "audit")
        assert (work / "audit" / r.CHECKSUM).read_bytes() == (bundle / r.CHECKSUM).read_bytes()
        handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(bundle))
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                mirror = f"http://127.0.0.1:{server.server_port}/prebuilt"
                r.probe_prebuilt(bundle / PACKAGE, work / "consumer", mirror, True)
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--assemble-from", type=Path)
    args = parser.parse_args()
    if args.assemble_from:
        assemble(args.assemble_from.resolve(), args.bundle.resolve())
    else:
        verify(args.bundle.resolve())
