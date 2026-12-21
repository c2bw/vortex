# Vortex 0.1.0 Provider Qualification Report (O / J2)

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
