# StepFun gateway — isolated CI test suites

Mock-based isolated verification for the StepFun gateway. Every suite
runs against a mock upstream on loopback with an isolated gateway copy:
**zero paid requests, zero real upstream calls, no real keys.**

Each suite carries the exact code snapshot it was verified against.
The suites reproduce the original verification results — they are
**not** tests of the repo-root code (see "Repo vs production" below).

## Repo vs production — read this first

- Production (2026-12-06, after the Key-table edit deploy 16:39) is
  gateway `b140b5f3…` / ledger `b152d849…` / adapter `0b842fe2…`.
  **No branch in this repo matches production**;
  `main` (f95c5ab) is far behind production.
- These suites are **pinned snapshots** of the code as verified at the
  time of each change (gateway/ledger/adapter SHAs per suite are in
  `MANIFEST-unit.md` / `MANIFEST-gateway.md`). A suite passing means
  "that snapshot still behaves as verified", not "current production
  passes".
- Do not "update" a snapshot to match `main` or production without
  re-running the original verification — that defeats the purpose.

## Layout

| Suite | Checks | Run | Time |
| --- | --- | --- | --- |
| `asr-adapter/` | 13 | `python3 -m unittest test_asr_adapter` | ~1 s |
| `tts-adapter/` | 11 (8+3) | `python3 test_tts_adapter.py` + `python3 -m unittest test_tts_tls` | ~1 s |
| `media-validation/` | 11 | `python3 test_media_validation.py` | ~1 s |
| `adapter/` | 18 | `python3 test_stepfun_adapter.py` | ~1 s |
| `budget-catalog/` | 12 | `python3 test_budget_reservation.py` | ~2 s |
| `budget-holdcap/` | 19 (16 pass, known drift) | `python3 test_budget_reservation.py` | ~3 s |
| `holdcap-200k/` | 5 | `python3 test_holdcap_200k.py` | ~1 s |
| `key-encrypted/` | 30 | `python3 test_key_encrypted.py` | ~5 s |
| `key-plaintext/` | 25, **0 pass — historical, not run in CI** | see its README | — |
| `legacy-fix/` | T1/T2/T3 + boot smoke | `bash run.sh` | ~5 s |
| `legacy-live-fix/` | 153 (22+45+21+65) | run the 4 `test_*.py` files | ~5 s |
| `log-inout/` | 143 (+ adapter 18 as 1 check) | `python3 test_log_inout.py` | ~12 min |
| `frame-obs-45s/` | 126 (+ adapter 18 as 1 check) | `python3 test_frame_obs_45s.py` | ~12 min |
| `frame-obs/` | 126 (+ adapter 18 as 1 check) | `python3 test_frame_obs.py` | ~12 min |
| `obs-preview/` | 81 (+ adapter 18 as 1 check) | `python3 test_frame_obs.py` | ~1 min |
| `probe/` | 22 + 12 | `python3 test_probe.py` + `python3 test_other_window.py` | ~2 min |
| `client-disconnect/` | 15 | `python3 test_client_disconnect_settle.py` | ~1 min |
| `key-limit/` | 44 | `bash run.sh` | ~10 s |

Total: 18 suites, ~140 files, ~5.5 MB. Almost all suites are plain
`python3 test_*.py` scripts (custom `check()` + `N/M passed`, exit
0/1) or `python3 -m unittest` — **no pytest**. Deps: stdlib only,
except `cryptography` (AES-GCM Key storage; `pip install cryptography`).

## How each gateway suite works

The gateway suites (`log-inout`, `frame-obs-45s`, `frame-obs`,
`obs-preview`, `probe`, `client-disconnect`, `key-limit`) build an
isolated gateway at runtime:

- `prod-current/` (or `prod-base/` / `iso/`) is copied to a `/tmp`
  work dir, the suite's new `gateway.py` / `ledger.py` /
  `stepfun_adapter.py` are overlaid, and the upstream URLs are
  rewritten to the mock on loopback.
- The mock upstream serves canned usage snapshots and SSE streams;
  the gateway settles against them. The official Step Plan usage
  endpoint is probed against the mock, never the real API.
- Fixed loopback ports per suite (run sequentially within a job):
  `log-inout` 8895/8793, `frame-obs-45s` + `frame-obs` 8893/8791
  (same ports — never run concurrently), `obs-preview` 8894/8792,
  `probe` 8891/8789 (+ other-window 8892/8790),
  `client-disconnect` 8897/8795, `key-limit` 18780/18779.
  Unit suites use ephemeral ports.
- Fixed `/tmp/kivastep-*` work dirs hold throwaway state
  (`state.sqlite`, `admin.pass`, `stepfun.key`, AEAD key file) that is
  regenerated on every run. Nothing is written to the repo except
  `tests/probe/isolated/`, which `test_probe.py` rebuilds from
  `prod-base/` on every run — it is gitignored, never committed.

## Local run

```bash
pip install cryptography        # or use a venv that has it
cd tests/asr-adapter && python3 -m unittest test_asr_adapter
cd ../key-limit && bash run.sh  # needs PYTHON with cryptography if
                                # python3 lacks it: PYTHON=/path/to/python bash run.sh
```

Run suites sequentially — the gateway suites bind fixed ports and
fixed `/tmp` work dirs. `key-limit/run.sh` kills any previous run of
its own isolation by port before starting.

## Known issues (not packaging bugs)

- **`budget-holdcap` 16/19.** Pre-existing drift between the
  `MODEL_CATALOG` 3-tuple in this snapshot and the test's 2-tuple
  unpack, plus `MAX_HOLD_CREDITS=100000` capping media estimates
  (2 failures + 1 error; one failure is `100000 != 14681344`).
  CI runs it with `continue-on-error: true`, non-blocking.
- **`key-plaintext` 0/25, historical.** Plaintext Key storage was
  replaced by AES-256-GCM encryption (2026-12-06). The test is kept
  for the record; see `tests/key-plaintext/README.md`. Not run in CI.
- **`frame-obs-45s` packaged change (the only code change in this
  tree).** The original test read `BASE/key-encryption-test.key`, a
  throwaway file that is not shipped (no `*.key` in the repo). The
  packaged test generates the 32-byte AEAD key with `os.urandom(32)`
  into the `/tmp` work dir before creating the `Ledger` — same
  approach as `log-inout` and `client-disconnect`. Verified 126/126.
- **`log-inout` / `frame-obs` full runs.** Byte-identical to source
  (see manifests) with assembled-ISO import checks passing; the full
  ~12 min runs were not repeated in the 2026-12-06 rebuild — the
  original verifications stand (143 and 126 respectively).

## Source mapping notes (rebuild 2026-12-06)

The suite sources were pinned by file identity, not by directory name:

- `frame-obs-45s/` is `kivastep-logs-partial-refresh/test_frame_obs_45s.py`
  (the 45 s first-event suite; the only test that reads
  `BASE/key-encryption-test.key`), with `prod-current/` rebuilt from
  the pre-refresh base gateway `558d7a53…` + ledger `3125663c…` /
  adapter `0b842fe2…`.
- `frame-obs/` is `kivastep-frame-obs/test_frame_obs.py` (126 checks).
- `obs-preview/` is `kivastep-obs-preview/test_frame_obs.py`
  (81 checks, preview gate, no 45 s waits).

## Secrets

No real keys, passwords, tokens, or databases in this tree. The only
key-like literals are test fixtures: mock upstream key
`sk-test-…`, `password="…"` literals in tests, `ksm_test_*` tokens
ending `0123456789abcdef`, and throwaway credentials generated fresh
at runtime (`secrets.token_hex` / `os.urandom(32)`). No `.key` /
`.pass` / `.sqlite*` / `.tar.gz` / `.log` / `__pycache__` files are
committed (`.gitignore`).
