#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
interop_temp=$(mktemp -d)
trap 'rm -rf "$interop_temp"' EXIT
export VORTEX_REFERENCE_OUTPUT="$interop_temp/reference.vortex"

cargo test --manifest-path native/vortex_nif/Cargo.toml --locked --test reference -- --nocapture
"${VORTEX_PYTHON:-python3}" scripts/fixtures.py --verify "$VORTEX_REFERENCE_OUTPUT"
