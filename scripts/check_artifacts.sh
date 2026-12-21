#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
cargo fmt --manifest-path native/vortex_nif/Cargo.toml -- --check
cargo clippy --manifest-path native/vortex_nif/Cargo.toml --locked --all-targets -- -D warnings
cargo test --manifest-path native/vortex_nif/Cargo.toml --locked
mix check
mix docs --warnings-as-errors
mix hex.build --output "$1"
