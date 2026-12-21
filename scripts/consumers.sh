#!/usr/bin/env bash
# Runs the separate consumer applications against the packaged source.
#
#   scripts/consumers.sh [profile...]     (default: core explorer nx kino phoenix)
#
# Builds the package with `mix hex.build --unpack`, then compiles each consumer profile in
# examples/consumer against that unpacked tree (VORTEX_SOURCE), so only packaged files are
# used. Dependencies resolve from the committed lock files; HEX_OFFLINE=1 uses the local
# Hex cache. The native crate shares the repository's Cargo target directory to reuse
# compiled dependencies; the crate itself is rebuilt from the unpacked sources.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
work="${VORTEX_CONSUMER_WORK:-$(mktemp -d)}"
profiles=("$@")
[ ${#profiles[@]} -eq 0 ] && profiles=(core explorer nx kino phoenix)

cleanup() { if [ -z "${VORTEX_CONSUMER_WORK:-}" ]; then rm -rf "$work"; fi; }
trap cleanup EXIT

(cd "$root" && VORTEX_PACKAGE_WITHOUT_CHECKSUMS=1 MIX_ENV=prod mix hex.build --unpack -o "$work/vortex" >/dev/null)
test -f "$work/vortex/native/vortex_nif/Cargo.lock"
test ! -e "$work/vortex/test"
echo "packaged source: $work/vortex ($(find "$work/vortex" -type f | wc -l) files)"

export VORTEX_BUILD_FROM_SOURCE=1
export VORTEX_SOURCE="$work/vortex"
export VORTEX_EXAMPLE_DIR="$work/data"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/native/vortex_nif/target}"
cd "$work/vortex/examples/consumer"

for profile in "${profiles[@]}"; do
  echo "== $profile"
  VORTEX_EXAMPLE="$profile" mix deps.get --check-locked >/dev/null
  VORTEX_EXAMPLE="$profile" mix run "$profile.exs"
done
