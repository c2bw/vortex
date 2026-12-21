# Vortex consumer examples

Separate Mix applications that depend on Vortex, one profile per adapter. Run all of
them against the packaged source from the repository root:

```sh
HEX_OFFLINE=1 scripts/consumers.sh            # core explorer nx kino phoenix
scripts/consumers.sh nx kino                  # selected profiles
```

Or run a profile from this directory against the checkout:

```sh
mix deps.get && mix run core.exs
VORTEX_EXAMPLE=explorer mix deps.get && VORTEX_EXAMPLE=explorer mix run explorer.exs
VORTEX_EXAMPLE=nx mix deps.get && VORTEX_EXAMPLE=nx mix run nx.exs
VORTEX_EXAMPLE=kino mix deps.get && VORTEX_EXAMPLE=kino mix run kino.exs
VORTEX_EXAMPLE=phoenix mix deps.get && VORTEX_EXAMPLE=phoenix mix run phoenix.exs
```

Every profile verifies the E7 fixture (`e7.exs`): 1,000,003 events indexed
from zero, of which the 10,001 with `rem(id, 100) == 0` failed, first ID 0 and last ID
1,000,000. Each profile reads it through a local path, immutable bytes and a loopback
HTTP range server (`range_server.exs`), then checks the count, first and last ID and the
sum of the projected durations:

- core: a streaming reduction over native batches;
- explorer: an eager Explorer import and per-batch frames, plus the Explorer rows of the
  schema fidelity matrix (`explorer_fidelity.json`, rewritten with `VORTEX_UPDATE=1`);
- nx: 4,096-row tensors with the final uneven batch of 1,809 rows kept, dropped or padded
  with a row mask, and the null policies for nullable tensors;
- kino: bounded previews, output escaping and disposal of closed or orphaned handles;
- phoenix: the summary served as JSON by a Phoenix endpoint and fetched over HTTP. Set
  `VORTEX_SERVE=1` to keep serving it, and `VORTEX_PORT` to choose the port.

The fixture is written once to `VORTEX_EXAMPLE_DIR` (default: a temporary directory).
Each profile prints its peak resident set size. The caller owns ingestion durability and
retention.
