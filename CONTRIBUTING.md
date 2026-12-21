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
```

To check a real S3-compatible server, with a bucket and access key made for testing, build the release library and run `scripts/s3_live.py`. It takes under a minute, writes about 200 MB in a new `vortex-test-<random>/` folder and deletes only what it wrote.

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

To compare with upstream Rust and the Python binding on public datasets, run `bench/public.exs`, which describes its layers. It downloads 225 MB once and takes about a minute after that.

```sh
MIX_ENV=prod mix run --no-compile bench/public.exs
```

The mismatch command should exit with a parity error. Use `--rows 10000000` for the larger timing profile and retain the complete raw JSON. Run the following campaigns individually, with adequate local disk for the large RSS fixtures.

```sh
MIX_ENV=prod mix run --no-compile scripts/rss_plateau.exs
MIX_ENV=prod VORTEX_SOAK_SECONDS=1800 mix run --no-compile scripts/soak.exs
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

## Combined package rehearsal

On private pushes the packaged-consumer and packaged-alpine jobs provide separate receipts. The combined-package job validates commit, diff, lockfiles, packaged inputs and native archive digests. The verify-combined jobs install the same archive with compiler shims on Linux and macOS. Check those jobs on the intended release SHA. Nothing is published.

For a local rehearsal, unpack the five same-run artifacts under receipts/private-candidate-<target> and use a fresh output directory.

```sh
python3 scripts/combined_candidate.py combined --assemble-from receipts
HEX_OFFLINE=0 python3 scripts/combined_candidate.py combined
```

## Releasing

The version is `@version` in `mix.exs`. Also change it in `native/vortex_nif/Cargo.toml` and `Cargo.lock`, and, for a new minor version, in the install lines of `README.md`, `guides/getting_started.md` and `livebooks/vortex.livemd`. A test compares those lines with `mix.exs`.

1. Replace "unreleased" in `CHANGELOG.md` with the date, commit and push. Wait for the `Check` workflow to pass.
2. Download its `combined-private-package` artifact: the five archives in `prebuilt/`, and `checksum-Elixir.Vortex.Native.exs`. It is only made while the repository is private.
3. Tag that commit `v<version>` and push the tag.
4. Create a GitHub release for the tag with the five archives. The repository must be public, because Mix downloads them without signing in.
5. Check that an archive downloads without signing in, for example with `curl -fIL`.
6. Copy the checksum file to the root of the checkout. Without it, the package makes everyone build from source.
7. Run `mix hex.build` and check that the checksum file is listed. Then run `mix hex.publish`, which also publishes the documentation.
8. In a new project outside the checkout, install the package from Hex on a machine without Rust. Then remove the checksum file from the checkout.
