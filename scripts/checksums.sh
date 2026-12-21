#!/usr/bin/env bash
# Writes checksum-Elixir.Vortex.Native.exs for this version with RustlerPrecompiled's own task,
# which downloads every archive of the GitHub release and fails if one is missing.
#
#   scripts/checksums.sh
#
# VORTEX_PRECOMPILED_BASE_URL names another place for the archives, as in the rehearsals.
# Works in temporary folders, so that no cached archive or older build can be used.
set -euo pipefail

cd "$(dirname "$0")/.."
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

export MIX_ENV=prod MIX_BUILD_PATH="$work/build"
export RUSTLER_PRECOMPILED_GLOBAL_CACHE_PATH="$work/cache"
rm -f checksum-Elixir.Vortex.Native.exs

# The task needs Vortex.Native to be compiled, which records the names of the archives, but not
# the library itself.
export VORTEX_BUILD_FROM_SOURCE=1
without_library() {
  elixir -e 'Application.put_env(:vortex, Vortex.Native, skip_compilation?: true)' -S mix "$@"
}
without_library compile
without_library rustler_precompiled.download Vortex.Native --all --print --no-config
