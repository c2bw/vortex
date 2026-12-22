# Platforms and installation

Rehearsed on 2026-12-22 with the package built from `1f2cfd8`, version 0.1.2, without publishing.
All targets of one candidate must have the same packaged files, revision and lock files, or merging
their receipts fails.

| Platform | State | How |
| --- | --- | --- |
| Linux x86-64, glibc | @@GNU@@ | Elixir 1.17.3, OTP 27 (the oldest supported), Debian 12, in Docker |
| Linux x86-64, musl | PASS | Elixir 1.20.5, OTP 29 (the newest), Alpine, in Docker |
| Linux ARM64, glibc | UNVERIFIED for this candidate | needs `package.yml` on GitHub |
| Linux ARM64, musl | UNVERIFIED for this candidate | needs `package.yml` on GitHub |
| macOS, Apple silicon | UNVERIFIED for this candidate | needs `package.yml` on GitHub |

Release 0.1.2 passed on all five in CI, before and after it was published. Nothing was pushed since,
so the changes since then have not run on the last three.

## What a rehearsal checks

For each platform, with the packaged files only, in a project outside of the repository:

- Installing the precompiled library with no Rust to be found, then the examples, and an OTP
  release that starts, and that stops while a scan is waiting.
- A download that does not match its checksum is refused.
- A package without the checksum file is refused, and never compiles by itself.
- `VORTEX_BUILD_FROM_SOURCE=1` builds from the same package.
- The library links to the right libc. On glibc, it must not need more than 2.35@@GLIBC@@.

`mix test` also checks that an unsupported platform gets a message with what to do
(`native_build_test.exs`), `check_release.exs` the files of the package, and
`third_party_notices.py` that the notices match `Cargo.lock`.

## Limits

- The libraries are built for the baseline of their architecture, without `target-cpu`, and choose
  faster instructions when they run. They were only run on a Xeon Gold 5118, not on an older CPU.
- The combined list of checksums was built here for the two x86-64 targets. All five come together in `release.yml`.

## Reproduction

```sh
scripts/alpine.sh BUNDLE
cargo build --manifest-path native/vortex_nif/Cargo.toml --locked --release
python3 scripts/private_rehearsal.py native/vortex_nif/target/release/libvortex_nif.so BUNDLE \
  --max-glibc 2.35 --merge-from OTHER_BUNDLE
```

`package.yml` runs the same for all five platforms. After publishing, `published.yml` installs from
Hex on each.
