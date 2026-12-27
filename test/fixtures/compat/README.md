# Files of upstream's compatibility suite

Written by the Vortex project for [`vortex-compat`](https://github.com/vortex-data/vortex/tree/0.97.0/vortex-test/compat-gen)
and read by `test/contract/compat_test.exs`. Apache-2.0, Copyright the Vortex contributors.

- `<version>/` has the files and the manifest that this version of the engine published at
  `https://vortex-compat-fixtures.s3.amazonaws.com/v<version>/arrays/`, without the samples of
  ClickBench and TPC-H, which are larger. Never change them.
- `expected/` has their values, the same for all versions. Upstream's tool builds these without
  reading a Vortex file. They were compressed with PyArrow.

After an upgrade of the engine, add the folder of its version. If it has new files, also add their
values, from a checkout of upstream at that version:

    cargo run -p vortex-compat --locked -- dump-expected --output expected
