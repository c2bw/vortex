# Contributing to Vortex

Use one of the compatibility pairs in the [README](README.md) and the Rust version in [rust-toolchain.toml](rust-toolchain.toml). Install Python 3.14 and the pinned fixture requirements into a separate environment.

```sh
python3.14 -m venv .venv
.venv/bin/python -m pip install -r scripts/provider-requirements.txt
export VORTEX_PYTHON="$PWD/.venv/bin/python"
mix deps.get --check-locked
mix check
MIX_ENV=test mix vortex.capabilities --check --release
MIX_ENV=test mix run scripts/api_manifest.exs --check
mix docs --warnings-as-errors
cargo fmt --manifest-path native/vortex_nif/Cargo.toml -- --check
cargo clippy --manifest-path native/vortex_nif/Cargo.toml --locked --all-targets -- -D warnings
cargo test --manifest-path native/vortex_nif/Cargo.toml --locked
scripts/interop.sh
"$VORTEX_PYTHON" scripts/r2_smoke.py --offline
mix test --only interop
```

To check a real S3-compatible server, with a bucket and access key made for testing, build the release library and run `scripts/s3_live.py`. It takes a few minutes, writes up to 300 MB in about 1,200 files in a new `vortex-test-<random>/` folder and deletes only what it wrote.

```sh
MIX_ENV=prod mix compile --force
export VORTEX_S3_ENDPOINT=https://s3.example.com VORTEX_S3_BUCKET=test VORTEX_S3_REGION=us-east-1
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
"$VORTEX_PYTHON" scripts/s3_live.py
```

Use the checked-in Python and Rust fixtures for format changes. Add a test through the public operation or the native interface that owns the regression. Keep the public capability matrix and API inventory current with `mix vortex.capabilities` and `mix run scripts/api_manifest.exs`. After changing `Cargo.lock`, run `cargo fetch --locked` and `scripts/third_party_notices.py`.

## Performance and qualification

Build the release NIF immediately before an isolated benchmark. Local Mix environments may share the checkout's `priv/native` directory. Confirm the loaded NIF hash and keep other builds and measurements off the runner during timings.

```sh
MIX_ENV=prod mix compile --force --warnings-as-errors
sha256sum priv/native/vortex_nif.so native/vortex_nif/target/release/libvortex_nif.so
MIX_ENV=prod mix run --no-compile bench/abcd.exs --profile full --rows 1000000 \
  --output /tmp/vortex-abcd.json
MIX_ENV=prod mix run --no-compile bench/abcd.exs --case take_100000 --test-mismatch
MIX_ENV=prod mix run --no-compile scripts/scheduler_diag.exs --output /tmp/vortex-scheduler.json
```

To compare with upstream Rust and the Python binding on public datasets, run `bench/public.exs`, which describes its layers. It downloads 225 MB once and takes about two minutes after that. Its takes include the patterns of upstream's random access benchmark. `bench/clickbench.exs` runs queries of ClickBench on a million rows, next to DuckDB, and checks that both return the same values. It downloads 118 MB once.

```sh
MIX_ENV=prod mix run --no-compile bench/public.exs
```

The mismatch command should exit with a parity error. Use `--rows 10000000` for the larger timing profile and retain the complete raw JSON. Run the following campaigns individually, with adequate local disk for the large RSS fixtures.

```sh
MIX_ENV=prod mix run --no-compile scripts/memory_study.exs ~/.cache/vortex-study /tmp/vortex-memory.json
MIX_ENV=prod VORTEX_SOAK_SECONDS=3600 mix run --no-compile scripts/soak.exs
VORTEX_NATIVE_MODE=release mix test --only stress --warnings-as-errors --seed 0
```

Generate a local private package on its target platform. Set `HEX_OFFLINE=0` for a fresh environment that needs to fetch locked dependencies. Use `--merge-from` with rehearsed bundles built from the same source candidate to combine checksums.

```sh
cargo build --manifest-path native/vortex_nif/Cargo.toml --locked --release
"$VORTEX_PYTHON" scripts/private_rehearsal.py \
  native/vortex_nif/target/release/libvortex_nif.so release-artifacts/candidate
HEX_OFFLINE=1 scripts/consumers.sh
```

The measurements behind the README and guides are in [bench/results](bench/results). [Security reporting](SECURITY.md) covers suspected vulnerabilities.

For Alpine Linux, `scripts/alpine.sh <bundle dir>` does the same in a container and needs Docker.

After each release, and before changing the version again, nothing under `test/fixtures/release/` may change for that version. For a new version, run `MIX_ENV=test mix run scripts/release_fixtures.exs` once: later versions must keep reading those files.

`test/fixtures/compat/` has files of upstream's own compatibility suite, with their values. Its [README](test/fixtures/compat/README.md) says what to add after an upgrade of the engine. The `Local qualification` workflow checks the files of every upstream version up to ours, about 170 MB, as does `mix test --only compat`.

## Combined package rehearsal

`package.yml` rehearses installing the package on x86-64 Linux for every push, and on all platforms for every release, every week, and when you start the `Local qualification` workflow by hand. Do that before a release that changes the native build. The packaged-consumer and packaged-alpine jobs build the library on each platform and rehearse an install there: without Rust, with a corrupted archive, without the checksum file, and from source. The combined-package job checks that their commit, diff, lockfiles, packaged inputs and archives agree, and writes the checksum file with `scripts/checksums.sh`. The verify-combined jobs install the result. Nothing is published.

For a local rehearsal, unpack the five same-run artifacts under receipts/private-candidate-<target> and use a fresh output directory.

```sh
python3 scripts/combined_candidate.py combined --assemble-from receipts
HEX_OFFLINE=0 python3 scripts/combined_candidate.py combined
```

## Installing the native library

`lib/vortex/native_build.ex` decides between downloading and building, and lists the platforms. A checkout builds from source. A package downloads, and stops with instructions if it cannot: it never falls back to building, which is how 0.1.0 made everyone compile Rust. `mix hex.build` fails without `checksum-Elixir.Vortex.Native.exs`; rehearsals that add the file later set `VORTEX_PACKAGE_WITHOUT_CHECKSUMS=1`. That file is made for each release and is not committed. Never write it by hand.

## Releasing

The version is `@version` in `mix.exs`. Also change it in `native/vortex_nif/Cargo.toml` and `Cargo.lock`, and, for a new minor version, in the install lines of `README.md`, `guides/getting_started.md` and `livebooks/vortex.livemd`. A test compares those lines with `mix.exs`.

1. Replace "unreleased" in `CHANGELOG.md` with the date, commit and push. Wait for the `Check` workflow to pass.
2. Tag that commit `v<version>` and push the tag. The `Release` workflow builds and tests all platforms again, makes the GitHub release with the five archives, downloads them back to write their checksums, and installs the resulting package from the release on each system. Wait for it to pass.
3. In a clean checkout of the tag, run `mix deps.get`, then `scripts/checksums.sh`, which writes the checksum file from the archives of the release.
4. Run `mix hex.publish`, which also publishes the documentation. It first runs `elixir scripts/check_release.exs package`, and stops unless the versions, tag, archives, checksums and contents of the package agree.
5. Run the `Published package` workflow on the tag. It compares the package on Hex with the tag and installs it on each system without Rust.
6. Remove the checksum file: with it, the checkout would use the released library instead of building your changes.

If the `Release` workflow fails before making the GitHub release, fix the problem, move the tag and push it again. Once the release exists, its archives must not change: release a new patch version instead.
