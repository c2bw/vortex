#!/usr/bin/env bash
# Builds the native library for Alpine Linux and rehearses installing the package there, as
# scripts/private_rehearsal.py does elsewhere. Needs Docker.
#
#   scripts/alpine.sh <bundle dir>
#
# Everything it writes goes to the bundle and to _build/alpine, which later runs reuse. Set
# ALPINE_WORK for another folder, and CARGO_BUILD_JOBS to limit the build.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$1" "${ALPINE_WORK:=$root/_build/alpine}"
bundle="$(cd "$1" && pwd)"
work="$(cd "$ALPINE_WORK" && pwd)"
image=vortex-alpine
rust="$(sed -n 's/^channel = "\(.*\)"/\1/p' "$root/rust-toolchain.toml")"

docker build -q -t "$image" --build-arg RUST="$rust" - <<'DOCKERFILE'
FROM elixir:1.20-alpine
ARG RUST
RUN apk add --no-cache build-base bash clang-dev git python3 rustup tar
ENV RUSTUP_HOME=/opt/rustup PATH=/opt/cargo/bin:$PATH
RUN CARGO_HOME=/opt/cargo rustup-init -y -q --profile minimal -c rustfmt -c clippy --default-toolchain $RUST
DOCKERFILE

# The copy leaves builds for other systems behind, and keeps the repository unchanged.
docker run --rm --init -u "$(id -u):$(id -g)" \
  -e HOME=/work/home -e CARGO_HOME=/work/cargo -e CARGO_TARGET_DIR=/work/target \
  -e CARGO_BUILD_JOBS -e HEX_OFFLINE=0 \
  -v "$root:/repo:ro" -v "$work:/work" -v "$bundle:/bundle" "$image" bash -euo pipefail -c '
    mkdir -p "$HOME"
    rm -rf /work/bundle
    source="$(mktemp -d)/vortex"
    git config --global --add safe.directory "*"
    git clone -q /repo "$source"
    cd "$source"
    (cd /repo && git diff --binary HEAD) | git apply --allow-empty
    (cd /repo && git ls-files -z --others --exclude-standard | tar -c --null -T -) | tar -x
    mix local.hex --force >/dev/null
    mix local.rebar --force >/dev/null
    mix deps.get --check-locked
    # The rehearsal builds offline, and needs the crates of every platform.
    cargo fetch --manifest-path native/vortex_nif/Cargo.toml --locked
    # Run from the crate, so that Cargo finds its settings for musl.
    (cd native/vortex_nif && cargo build --locked --release)
    CARGO_NET_OFFLINE=true python3 scripts/private_rehearsal.py \
      "$CARGO_TARGET_DIR/release/libvortex_nif.so" /work/bundle/new --target "$(uname -m)-unknown-linux-musl"
    cp -r /work/bundle/new/. /bundle/
  '
