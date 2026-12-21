#!/usr/bin/env python3
"""Write THIRD_PARTY_NOTICES.txt: the licenses of the crates linked into the native library.

  python3 scripts/third_party_notices.py          write the file
  python3 scripts/third_party_notices.py --check  fail if the file is out of date

Reads the locked dependency graph and the license files in the local Cargo registry. Run
`cargo fetch --locked` in native/vortex_nif first. Build-time dependencies are not linked and
are left out.
"""

import json
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
CRATE = ROOT / "native/vortex_nif"
OUTPUT = ROOT / "THIRD_PARTY_NOTICES.txt"
TARGETS = (
    "x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "aarch64-apple-darwin",
    "x86_64-unknown-linux-musl", "aarch64-unknown-linux-musl",
)
LICENSE_FILE = re.compile(r"(licen[sc]e|copying|notice|copyright|unlicense)([-_.].*)?$", re.I)
CODE = {".rs", ".py", ".go", ".c", ".h", ".sh", ".pl"}
# Vendored C libraries keep their license up to three levels below the crate root.
MAX_DEPTH = 4


def linked_packages():
    packages = {}
    for target in TARGETS:
        metadata = json.loads(subprocess.check_output(
            ["cargo", "metadata", "--offline", "--locked", "--format-version", "1",
             "--filter-platform", target], cwd=CRATE))
        nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
        by_id = {package["id"]: package for package in metadata["packages"]}
        pending, seen = [metadata["resolve"]["root"]], set()
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            pending += [dep["pkg"] for dep in nodes[current]["deps"]
                        if any(kind["kind"] is None for kind in dep["dep_kinds"])]
        packages.update((i, by_id[i]) for i in seen if by_id[i]["source"])
    return sorted(packages.values(), key=lambda p: (p["name"], p["version"]))


def license_texts(package):
    root = Path(package["manifest_path"]).parent
    for directory, folders, files in os.walk(root):
        depth = len(Path(directory).relative_to(root).parts)
        folders[:] = sorted(folders) if depth + 1 < MAX_DEPTH else []
        for name in sorted(files):
            path = Path(directory) / name
            if LICENSE_FILE.match(name) and path.suffix not in CODE:
                text = path.read_text(errors="replace")
                yield "\n".join(line.rstrip() for line in text.splitlines()).strip()


def render():
    packages = linked_packages()
    texts, missing = {}, []
    for package in packages:
        label = f'{package["name"]} {package["version"]}'
        found = {text for text in license_texts(package) if text}
        if not found:
            missing.append(label)
        for text in sorted(found):
            texts.setdefault(text, []).append(label)
    apache = next(text for text in texts if "Apache License" in text and "APPENDIX" in text
                  and text.startswith("Apache License"))
    texts[apache] = sorted({*texts[apache], *missing})

    lines = ["Third-party notices for the Vortex native library", "",
             "The precompiled library contains the crates below. Each is used under its own license.",
             "Crates that ship no license file are listed under the Apache License 2.0, which all of",
             "them offer.", ""]
    for package in packages:
        license = package["license"] or "see the text below"
        if not (package["license"] or "").count("Apache-2.0") and \
                f'{package["name"]} {package["version"]}' in missing:
            raise SystemExit(f'{package["name"]} has no license file and is not under Apache-2.0')
        source = package["repository"] or f'https://crates.io/crates/{package["name"]}'
        lines.append(f'- {package["name"]} {package["version"]}: {license} ({source})')
    for text, labels in sorted(texts.items(), key=lambda item: item[1]):
        lines += ["", "=" * 80, "Used by: " + ", ".join(labels), "-" * 80, "", text]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    content = render()
    if "--check" in sys.argv[1:]:
        if not OUTPUT.exists() or OUTPUT.read_text() != content:
            raise SystemExit(f"{OUTPUT.name} is out of date: run scripts/third_party_notices.py")
    else:
        OUTPUT.write_text(content)
        print(f"Wrote {OUTPUT.name}: {len(content)} bytes")
