"""Assemble the rehearsals of every platform, or install a package on a native runner.

combined_candidate.py <bundle> --assemble-from <receipts>   merge them into one package
combined_candidate.py <bundle>                              install it, from a local mirror
combined_candidate.py <package.tar> --released              install it, from the GitHub release
"""
import argparse
import contextlib
import functools
import hashlib
import http.server
import os
from pathlib import Path
import shutil
import tempfile
import threading

import private_rehearsal as r

PACKAGE = f"vortex-{r.VERSION}-private.tar"


@contextlib.contextmanager
def serve(directory):
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(directory))
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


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
        # The same script as for a release, so that it is tested on every push.
        with serve(output) as url:
            r.run(["scripts/checksums.sh"], r.ROOT, dict(os.environ, VORTEX_PRECOMPILED_BASE_URL=f"{url}/prebuilt"))
        manifest = output / r.CHECKSUM
        shutil.move(r.ROOT / r.CHECKSUM, manifest)
        for record in records.values():
            entry = f'"{record["archive"]}" => "sha256:{record["archive_sha256"]}"'
            assert entry in manifest.read_text(), entry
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
        with serve(bundle) as url:
            r.probe_prebuilt(bundle / PACKAGE, work / "consumer", f"{url}/prebuilt", True)


def verify_released(package):
    if not __debug__:
        raise RuntimeError("Verification requires Python assertions")
    with tempfile.TemporaryDirectory() as tmp:
        r.probe_prebuilt(package, Path(tmp) / "consumer", None, True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--assemble-from", type=Path)
    parser.add_argument("--released", action="store_true")
    args = parser.parse_args()
    if args.assemble_from:
        assemble(args.assemble_from.resolve(), args.bundle.resolve())
    elif args.released:
        verify_released(args.bundle.resolve())
    else:
        verify(args.bundle.resolve())
