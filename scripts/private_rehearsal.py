#!/usr/bin/env python3
"""Package the local NIF, audit tarball contents, and rehearse private install paths.

Exercises on the unpacked Hex tarball outside the repository:
  1. Normal precompiled install from a loopback private mirror with Rust unavailable
     (including doc walkthrough, clean OTP release boot, and shutdown while a scan is parked).
  2. Rejection of a corrupted mirrored artifact by mandatory SHA-256 checksum.
  3. Rejection of a package without the checksum file, instead of a silent source build.
  4. Forced source build (`VORTEX_BUILD_FROM_SOURCE=1`) from the identical packaged tarball.
"""

import argparse
import functools
import gzip
import hashlib
import http.server
import io
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tarfile
import tempfile
import threading

ROOT = Path(__file__).resolve().parents[1]
CHECKSUM = "checksum-Elixir.Vortex.Native.exs"
RECEIPTS = "verified-targets.json"

VERSION = re.search(r'@version "([^"]+)"', (ROOT / "mix.exs").read_text())[1]
TARGETS = tuple(re.findall(
    r'"([^"]+)"',
    re.search(r"@targets \[(.*?)\]", (ROOT / "lib/vortex/native_build.ex").read_text(), re.S)[1],
))
TARGET_ASSETS = {target: f"libvortex_nif-v{VERSION}-nif-2.16-{target}.so" for target in TARGETS}

MIX = """defmodule VortexPrivateProbe.MixProject do
  use Mix.Project

  def project do
    [app: :vortex_private_probe, version: "0.1.0", deps: [{:vortex, path: "../vortex"}]]
  end
end
"""

SHUTDOWN_PROBE = r"""
{:ok, _} = Application.ensure_all_started(:vortex)
dir = Path.join(System.tmp_dir!(), "vortex-rel-shut-#{System.unique_integer([:positive])}")
File.mkdir_p!(dir)
path = Path.join(dir, "events.vortex")
arr = Vortex.Array.from_columns!([{"id", [1, 2, 3, 4]}], schema: [{"id", :u64}])
:ok = Vortex.write(path, arr)
file = Vortex.open!(path)
{:ok, :ok} = Vortex.Native.test_barrier_arm(:first_poll, self())
spawn(fn -> Vortex.read(file) end)
receive do
  {:vortex_barrier, :first_poll, _gate} ->
    IO.puts("release-shutdown-parked-ok")
    File.rm_rf!(dir)
    System.stop(0)
after
  3_000 ->
    File.rm_rf!(dir)
    System.halt(2)
end
Process.sleep(:infinity)
"""


def run(args, cwd, env=None, capture=False, check=True):
    return subprocess.run(
        args, cwd=cwd, env=env, check=check, text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.STDOUT if capture else None,
    )


def extract_package(archive, target):
    target.mkdir()
    with tarfile.open(archive, "r") as outer:
        inner = outer.extractfile("contents.tar.gz")
        with tarfile.open(fileobj=io.BytesIO(inner.read()), mode="r:gz") as payload:
            names = payload.getnames()
            forbidden = (
                "bench/", "scripts/", "test/fixtures", "_build/", "deps/", "erl_crash", "docs/",
            )
            leaks = [n for n in names if any(bad in n for bad in forbidden)]
            assert not leaks, f"forbidden files leaked into Hex tarball: {leaks}"
            payload.extractall(target, filter="data")


def without_rust(directory, env):
    """Puts compilers in PATH that fail and leave the returned file behind."""
    shims = directory / "without-rust"
    shims.mkdir()
    marker = directory / "unexpected-rust"
    for compiler in ("cargo", "rustc", "rustup"):
        tool = shims / compiler
        tool.write_text(f'#!/bin/sh\ntouch "{marker}"\nexit 99\n')
        tool.chmod(0o755)
    env["PATH"] = f"{shims}:{os.environ['PATH']}"
    return marker


def base_env(directory):
    env = dict(
        os.environ,
        MIX_ENV="prod",
        XDG_CACHE_HOME=str(directory / "cache"),
        # macOS ignores XDG_CACHE_HOME, and a shared cache would hide a corrupted archive.
        RUSTLER_PRECOMPILED_GLOBAL_CACHE_PATH=str(directory / "cache/rustler_precompiled"),
    )
    env.setdefault("HEX_OFFLINE", "1")
    for variable in (
        "MIX_BUILD_PATH",
        "MIX_DEPS_PATH",
        "VORTEX_BUILD_FROM_SOURCE",
        "VORTEX_PRECOMPILED_BASE_URL",
        "VORTEX_NATIVE_MODE",
        "RUSTLER_PRECOMPILED_FORCE_BUILD_ALL",
    ):
        env.pop(variable, None)
    return env


def probe_prebuilt(archive, directory, endpoint, expect_valid):
    directory.mkdir()
    extract_package(archive, directory / "vortex")
    consumer = directory / "consumer"
    consumer.mkdir()
    (consumer / "mix.exs").write_text(MIX)
    shutil.copyfile(ROOT / "mix.lock", consumer / "mix.lock")
    shutil.copyfile(ROOT / "scripts/doc_walkthrough.exs", consumer / "walkthrough.exs")
    (consumer / "shutdown_probe.exs").write_text(SHUTDOWN_PROBE)

    env = base_env(directory)
    # Without an endpoint, the package downloads from its GitHub release, as for its users.
    if endpoint:
        env["VORTEX_PRECOMPILED_BASE_URL"] = endpoint
    marker = without_rust(directory, env)

    run(["mix", "deps.get", "--check-locked"], consumer, env)
    result = run(["mix", "compile", "--warnings-as-errors"], consumer, env,
                 capture=True, check=False)
    print(result.stdout)
    assert not marker.exists(), "precompiled install invoked the Rust toolchain"
    if not expect_valid:
        assert result.returncode != 0 and "checksum" in result.stdout.lower(), result.stdout
        print("PASS: corrupted precompiled archive rejected by checksum")
        return

    result.check_returncode()
    run(["mix", "run", "walkthrough.exs"], consumer, env)
    run(["mix", "release"], consumer, env)

    # Copy the built OTP release outside the build directory and boot it there.
    release_dir = directory / "standalone-release"
    shutil.copytree(consumer / "_build/prod/rel/vortex_private_probe", release_dir)
    release_bin = release_dir / "bin/vortex_private_probe"

    walkthrough_code = (consumer / "walkthrough.exs").read_text()
    run(
        [str(release_bin), "eval", f'Application.ensure_all_started(:vortex); {walkthrough_code}'],
        release_dir,
        env,
    )
    shut = run(
        [str(release_bin), "eval", SHUTDOWN_PROBE],
        release_dir,
        env,
        capture=True,
    )
    print(shut.stdout)
    assert "release-shutdown-parked-ok" in shut.stdout
    assert not marker.exists(), "precompiled release invoked the Rust toolchain"
    print("PASS: precompiled install, doc walkthrough, OTP release boot and parked-scan shutdown")


def probe_missing_checksums(archive, directory):
    """The mistake in the package of 0.1.0, which made everyone compile Rust."""
    directory.mkdir()
    extract_package(archive, directory / "vortex")
    assert not (directory / "vortex" / CHECKSUM).exists()
    consumer = directory / "consumer"
    consumer.mkdir()
    (consumer / "mix.exs").write_text(MIX)
    shutil.copyfile(ROOT / "mix.lock", consumer / "mix.lock")
    env = base_env(directory)
    marker = without_rust(directory, env)
    run(["mix", "deps.get", "--check-locked"], consumer, env)
    result = run(["mix", "compile"], consumer, env, capture=True, check=False)
    assert result.returncode != 0 and f"lacks {CHECKSUM}" in result.stdout, result.stdout
    assert "VORTEX_BUILD_FROM_SOURCE=1" in result.stdout, result.stdout
    assert not marker.exists(), "a package without checksums invoked the Rust toolchain"
    print("PASS: package without checksums rejected, with instructions")


def probe_source_build(archive, directory):
    directory.mkdir()
    extract_package(archive, directory / "vortex")
    consumer = directory / "consumer"
    consumer.mkdir()
    (consumer / "mix.exs").write_text(MIX)
    shutil.copyfile(ROOT / "mix.lock", consumer / "mix.lock")
    shutil.copyfile(ROOT / "scripts/doc_walkthrough.exs", consumer / "walkthrough.exs")

    env = base_env(directory)
    env["VORTEX_BUILD_FROM_SOURCE"] = "1"
    env.setdefault("CARGO_NET_OFFLINE", "true")
    # CI shares its target directory: dependencies are reused, and the packaged crate is still
    # compiled because its path differs. Without the variable, everything is built from scratch.
    env.setdefault("CARGO_TARGET_DIR", str(directory / "cargo-target"))

    run(["mix", "deps.get", "--check-locked"], consumer, env)
    run(["mix", "compile", "--warnings-as-errors"], consumer, env)
    run(["mix", "run", "walkthrough.exs"], consumer, env)
    print("PASS: forced source build from packaged Hex tarball")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def source_inputs(staged):
    manifest = [
        f"{digest(path)}  {path.relative_to(staged)}"
        for path in sorted(staged.rglob("*"))
        if path.is_file() and path.name != CHECKSUM
    ]
    return hashlib.sha256("\n".join(manifest).encode()).hexdigest()


def required_glibc(symbol_versions):
    versions = re.findall(r"\bGLIBC_(\d+)\.(\d+)", symbol_versions)
    return max((int(major), int(minor)) for major, minor in versions)


def native_target():
    machine = platform.machine()
    if platform.system() == "Darwin":
        return {"arm64": "aarch64-apple-darwin"}.get(machine)
    libc = "musl" if any(Path("/lib").glob("ld-musl-*")) else "gnu"
    return f"{machine}-unknown-linux-{libc}"


def inspect_library(path, target, max_glibc=None):
    native = native_target()
    if target != native:
        raise SystemExit(f"Run the {target} rehearsal on that native platform (found {native}).")
    if "-linux-" in target:
        elf = run(["readelf", "-h", "-n", "-V", str(path)], ROOT, capture=True).stdout
        libs = run(["ldd", str(path)], ROOT, capture=True, check=not target.endswith("musl")).stdout
        machine = "AArch64" if target.startswith("aarch64") else "Advanced Micro Devices X86-64"
        assert machine in elf, elf
        # Musl's ldd also tries to resolve the enif_ functions, which only the BEAM has.
        if target.endswith("musl"):
            # Alpine's own libgcc_s has symbols of version GLIBC_2.0, so look for the libraries.
            assert "libc.musl-" in libs and "libc.so.6" not in libs + elf, libs + elf
            return {"readelf -h -n -V": elf, "ldd": re.sub(r"Error relocating.*\n?", "", libs)}
        assert "libc.so.6" in libs and "not found" not in libs, libs
        needed = required_glibc(elf)
        if max_glibc and needed > tuple(map(int, max_glibc.split("."))):
            raise SystemExit(f"The library needs glibc {needed[0]}.{needed[1]}, above {max_glibc}.")
        return {"readelf -h -n -V": elf, "ldd": libs}

    arch = run(["lipo", "-archs", str(path)], ROOT, capture=True).stdout.strip()
    libs = run(["otool", "-L", str(path)], ROOT, capture=True).stdout
    build = run(["otool", "-l", str(path)], ROOT, capture=True).stdout
    assert "arm64" in arch.split(), arch
    return {"lipo -archs": arch, "otool -L": libs, "otool -l": build}


def target_provenance(target, native, archive, source_sha, diff_sha, input_hash, inspection):
    elixir_v = run(["elixir", "--version"], ROOT, capture=True).stdout.strip()
    rustc_v = run(["rustc", "-vV"], ROOT, capture=True).stdout.strip()
    return {
        "status": "pass", "target": target, "source_sha": source_sha,
        "tracked_diff_sha256": diff_sha, "packaged_inputs_sha256": input_hash,
        "mix_lock_sha256": digest(ROOT / "mix.lock"),
        "cargo_lock_sha256": digest(ROOT / "native/vortex_nif/Cargo.lock"),
        "native_sha256": digest(native),
        "archive": archive.name, "archive_sha256": digest(archive),
        "elixir": elixir_v, "rustc": rustc_v,
        "build_profile": "release",
        "compiler_environment": {
            name: os.environ.get(name) for name in (
                "RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CFLAGS", "CXXFLAGS",
                f"CARGO_TARGET_{target.upper().replace('-', '_')}_RUSTFLAGS",
                f"CARGO_TARGET_{target.upper().replace('-', '_')}_LINKER",
            )
        },
        "inspection": inspection,
    }


def merge_receipts(roots, good_mirror, input_hash, source_sha, diff_sha, target):
    merged = {}
    for root in roots:
        records = json.loads((root / RECEIPTS).read_text())
        for record in records:
            name = record["target"]
            if name in merged or name == target:
                raise ValueError(f"duplicate target {name}")
            assert record["status"] == "pass"
            assert record["packaged_inputs_sha256"] == input_hash, "packaged source differs by target"
            assert record["source_sha"] == source_sha, "source revision differs by target"
            assert record["tracked_diff_sha256"] == diff_sha, "tracked changes differ by target"
            assert record["mix_lock_sha256"] == digest(ROOT / "mix.lock"), "Mix lockfile differs by target"
            assert record["cargo_lock_sha256"] == digest(ROOT / "native/vortex_nif/Cargo.lock"), "Cargo lockfile differs by target"
            expected_archive = TARGET_ASSETS[name] + ".tar.gz"
            assert record["archive"] == expected_archive, "archive name does not match target"
            source = root / "prebuilt" / expected_archive
            assert digest(source) == record["archive_sha256"], f"archive checksum mismatch: {source}"
            destination = good_mirror / expected_archive
            shutil.copyfile(source, destination)
            merged[name] = record
    return merged


def deterministic_archive(native, name, archive):
    with archive.open("wb") as stream, gzip.GzipFile(filename="", fileobj=stream, mode="wb", mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w") as tar:
            info = tarfile.TarInfo(name)
            info.size = native.stat().st_size
            info.mode = 0o755
            with native.open("rb") as library:
                tar.addfile(info, library)


def write_provenance(bundle, records, checksums):
    (bundle / RECEIPTS).write_text(json.dumps(records, indent=2) + "\n")
    lines = [f"Private Vortex {VERSION} rehearsal. Each target passed on its native runner."]
    for record in records:
        lines.extend(["", *[f"{key}: {value}" for key, value in record.items() if key != "inspection"]])
        for command, output in record["inspection"].items():
            lines.extend([f"{command}:", *[f"  {line}" for line in output.splitlines()]])
    lines.extend(["", "sha256sums:", *[f"  {line}" for line in checksums], ""])
    (bundle / "PROVENANCE.txt").write_text("\n".join(lines))


def main(args):
    native = args.native.resolve()
    name = TARGET_ASSETS[args.target]
    inspection = inspect_library(native, args.target, args.max_glibc)
    final_bundle = args.bundle.resolve()
    final_bundle.parent.mkdir(parents=True, exist_ok=True)
    source_sha = run(["git", "rev-parse", "HEAD"], ROOT, capture=True).stdout.strip()
    raw_diff = subprocess.check_output(["git", "diff", "--binary", "HEAD"], cwd=ROOT)
    diff_sha = hashlib.sha256(raw_diff).hexdigest()

    with tempfile.TemporaryDirectory(prefix="vortex-rehearsal-", dir=final_bundle.parent) as work:
        work = Path(work)
        bundle = work / "bundle"
        bundle.mkdir()
        source = bundle / f"vortex-{VERSION}-source.tar"
        run(["mix", "hex.build", "--output", str(source)], ROOT,
            dict(os.environ, VORTEX_PACKAGE_WITHOUT_CHECKSUMS="1"))
        good_mirror = bundle / "prebuilt"
        good_mirror.mkdir()
        archive = good_mirror / f"{name}.tar.gz"
        deterministic_archive(native, name, archive)

        staged = work / "staged"
        extract_package(source, staged)
        input_hash = source_inputs(staged)
        other_records = merge_receipts(args.merge_from, good_mirror, input_hash, source_sha, diff_sha, args.target)
        archives = {record["archive"]: record["archive_sha256"] for record in other_records.values()}
        archives[archive.name] = digest(archive)
        entries = [f'{json.dumps(key)} => "sha256:{value}"' for key, value in sorted(archives.items())]
        checksum = "%{\n  " + ",\n  ".join(entries) + "\n}\n"
        (staged / CHECKSUM).write_text(checksum)
        (bundle / CHECKSUM).write_text(checksum)
        packaged = bundle / f"vortex-{VERSION}-private.tar"
        run(["mix", "hex.build", "--output", str(packaged)], staged)

        mirror = work / "mirror"
        mirror.mkdir()
        (mirror / "prebuilt").symlink_to(good_mirror, target_is_directory=True)
        bad_mirror = mirror / "corrupt-test"
        bad_mirror.mkdir()
        (bad_mirror / archive.name).write_bytes(b"corrupt archive")

        handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(mirror))
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            try:
                probe_prebuilt(packaged, work / "good", f"{base}/prebuilt", True)
                probe_prebuilt(packaged, work / "bad", f"{base}/corrupt-test", False)
            finally:
                server.shutdown()
                thread.join()

        probe_missing_checksums(source, work / "missing")
        probe_source_build(packaged, work / "source")
        record = target_provenance(args.target, native, archive, source_sha, diff_sha, input_hash, inspection)
        records = sorted([record, *other_records.values()], key=lambda item: item["target"])
        paths = [source, packaged, bundle / CHECKSUM, *sorted(good_mirror.iterdir())]
        checksums = [f"{digest(path)}  {path.relative_to(bundle)}" for path in paths]
        (bundle / "SHA256SUMS").write_text("\n".join(checksums) + "\n")
        write_provenance(bundle, records, checksums)
        shutil.copytree(bundle, final_bundle, dirs_exist_ok=True)

    print(f"Bundle written to {final_bundle}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("native", type=Path)
    parser.add_argument("bundle", type=Path)
    parser.add_argument(
        "--target",
        default="x86_64-unknown-linux-gnu",
        choices=sorted(TARGET_ASSETS.keys()),
    )
    parser.add_argument("--max-glibc", help="Reject a Linux library that needs a newer glibc, e.g. 2.35.")
    parser.add_argument(
        "--merge-from", type=Path, action="append", default=[],
        help="Add an existing native-runner bundle for the same candidate (repeat for additional targets).",
    )
    main(parser.parse_args())
