# Storage providers

| Provider | State | Checked with |
| --- | --- | --- |
| Moto 5, an emulator | PASS | the S3 tests with injected faults, and the live suite |
| SeaweedFS 4.59, self-hosted | PASS | the live suite, 20 of 20 checks |
| Amazon S3 | **UNVERIFIED** | no bucket and credentials were available |
| Cloudflare R2 | **UNVERIFIED** | no bucket and credentials were available |

Writing to and listing S3-compatible storage stays a *preview* for this reason. An emulator does not
show how a real provider throttles, orders conflicting writes or answers rare requests.

Measured on 2026-12-22: SeaweedFS at `0ee4c64` with the changes committed in `1cae503`
([raw data](provider-seaweedfs.json)), Moto at `1cae503` and again with the source of the final library, `46ed89a`.

## What the live suite checks

    export VORTEX_S3_ENDPOINT=https://s3.example.com VORTEX_S3_BUCKET=test VORTEX_S3_REGION=us-east-1
    export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
    "$VORTEX_PYTHON" scripts/s3_live.py --provider "Amazon S3" --output provider.json

Uploads in one request and in parts; that of eight writers of one name exactly one wins; whole and
partial reads, compared with an independent client; deadlines and killed writers, without parts left
behind; partitioned datasets and concurrent queries; keys with spaces, `%`, Unicode and reserved
characters, compared with the listing of boto3; files that another program wrote; more than 1,000
files; replaced credentials; deletion; files replaced while open; missing files and buckets; a wrong
secret. It writes only below a new `vortex-test-<random>/` and deletes only what it wrote.

The manual workflow `r2_manual.yml` runs it against R2 once the secrets are set.

## Differences between servers

- SeaweedFS joins repeated slashes in a key and stores `\` as `/`, so these names are checked only
  on Moto. The suite compares each name with what boto3 finds for it.
- A name has at most 1,024 bytes on S3. SeaweedFS also limits each part of a path to 255 bytes.

## Defects found

- Listing gave `:io` when any key under the prefix had an empty part, as `a//b.vortex` does, and
  dropped the last `/` of keys that stand for folders. The listing of `object_store` cleans up the
  names it receives. The library now sends and reads these requests itself (`1cae503`).
- Keys with `%` and some other characters were stored under an encoded name in 0.1.0 and 0.1.1.
  0.1.2 fixed this. Objects written before keep their name and are found under it; nothing is
  renamed. See the [remote guide](../../guides/remote_and_python_migration.md).

---

# Earlier: 0.1.0

## Summary

- **Offline Moto & loopback HTTP qualification**: **`PASS`** on release NIF `ad37f7aa54612d12a2d4fb225667bd7f9161f60f35cf82b79eee9e5e4e98679f` (`executable_inputs_sha256 = fc5599fd...`)
- **Live Cloudflare R2 qualification**: **`UNVERIFIED`** (no live R2 account, bucket, scoped credentials, or dedicated prefix present in this environment; preflight cleanly exited `2`)
- **Raw receipts**:
  - Offline Moto campaign: [`provider-offline-linux-x86_64.json`](provider-offline-linux-x86_64.json)
  - Live R2 preflight, not kept: `{"status": "unverified", "provider": "r2", "reason": "missing live R2 credentials or dedicated prefix"}`

## Verified Cases (Simulated / Offline vs Live)

| Scenario | Loopback HTTP (`RangeServer`) | Offline Moto (`scripts/r2_smoke.py --offline`) | Live Cloudflare R2 (`scripts/r2_smoke.py --live`) |
|---|---|---|---|
| Single PUT + create-only race (HTTP 412) | n/a (read-only HTTP) | **PASS** (16 single PUTs, 2 concurrent PUTs on `single-put-race.vortex`, 0 multipart creates) | **UNVERIFIED** (implemented in `test/integration/r2_test.exs`) |
| Genuine multi-part upload (`> 10 MiB` incompressible, `5 MiB` parts) | n/a | **PASS** (`12,587,852 B`, 3 real parts `[5 MiB, 5 MiB, remainder]`, `staged_bytes == bytes`, `upload_buffer_bytes == 5,242,880 B`, `VmHWM = 448.1 MiB`) | **UNVERIFIED** (implemented in `r2_test.exs` + `PartsCount >= 2` check in `r2_smoke.py`) |
| E7 ordered digest (`1,000,003` rows, `10,001` failures, IDs `0..1,000,000`) | **PASS** (`1,317,864 / 1,283,828 B` in 7 range requests) | **PASS** (exact SHA-256 `c5294ea07ba0...` matches local, binary, HTTP, Moto, and independent Python `vortex-data 0.97.0` download; `49` range requests, `4,807,863 B` across test checks) | **UNVERIFIED** (implemented in `r2_test.exs` + `r2_smoke.py`) |
| Simultaneous readers + unsorted duplicate sparse reads | **PASS** (`storage_test.exs`) | **PASS** (`s3_test.exs`, 88 total range GETs, isolated credential scopes `cred-a`/`cred-b`) | **UNVERIFIED** (implemented in `r2_test.exs`) |
| Same-length replacement (`:source_changed`) | **PASS** (412 & ignored-If-Match) | **PASS** (`s3_test.exs`) | **UNVERIFIED** (implemented in `r2_test.exs`) |
| Cancelled read mid-range | **PASS** (closes upstream socket) | **PASS** (`cancel-read.reached` confirmed) | **UNVERIFIED** (barrier-based check in `r2_test.exs`) |
| Real part-2 interruption (timeout & owner exit after `5 MiB` part 1) | n/a | **PASS** (`slow-part-2`, `owner-exit-part-2`: parts `[1, 2]`, `aborts == 1`, `0` completions) | Simulated on Moto by design (deterministic fault injection) |
| Ambiguous completion & receipt reconciliation | n/a | **PASS** (`lost-completion`, `lost-and-unavailable`, `slow-completion`, `embedded-error`) | Simulated on Moto by design |
| Expired token fast failure (400/403 non-retryable) | **PASS** (401/403) | **PASS** (`4` expired-token rejections) | n/a |
| Independent Python readback (`vortex-data 0.97.0`) | Verified in interop | **PASS** (`smoke`, `e7` exact digest/sum/bounds, `multipart` payload digest) | **UNVERIFIED** (implemented in `r2_smoke.py`) |
| Exact-key cleanup & zero pending uploads | n/a | **PASS** (`23` tracked keys verified 404, `multipart_pending == 0`, `required_abort == 0`, bucket `KeyCount == 0`) | **UNVERIFIED** (implemented in `r2_smoke.py` with `UNRESOLVED` on cleanup failure) |

## Reproduction

```sh
# Offline Moto + E7 + multipart + cleanup (16 S3 tests + Python verification)
VORTEX_NATIVE_MODE=release "$VORTEX_PYTHON" scripts/r2_smoke.py --offline \
  --output bench/results/provider-offline-linux-x86_64.json

# Live Cloudflare R2 (opt-in; requires dedicated disposable prefix and scoped credentials)
VORTEX_R2_ACCOUNT=... VORTEX_R2_BUCKET=... VORTEX_R2_TEST_PREFIX=vortex-ci-disposable \
  AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  "$VORTEX_PYTHON" scripts/r2_smoke.py --live --output provider-r2.json
```
