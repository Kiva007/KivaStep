# MANIFEST — unit suites (no live gateway process)

Rebuilt 2026-12-06. Every file below is byte-identical to its source
in `~/workspace/kivastep-*/` except where noted. SHAs are sha256,
first 12 hex chars. Run commands use the suite directory as cwd.

## asr-adapter — 13 checks, `python3 -m unittest test_asr_adapter`
Source: `~/workspace/kivastep-asr/` (top level).

| File | SHA | Notes |
| --- | --- | --- |
| test_asr_adapter.py | d38a5bc22b22 | 13 unittest methods |
| asr_adapter.py | 06d27ade44a8 | StepAudio 2.5 ASR adapter |
| ASR-ROLLOUT.md | d44cb0275632 | rollout notes |

Verified 2026-12-06: 13/13 OK.

## tts-adapter — 11 checks (8+3)
Source: `~/workspace/kivastep-tts/` (top level).

| File | SHA | Notes |
| --- | --- | --- |
| test_tts_adapter.py | 6960b2902f0b | 8 methods; run directly |
| test_tts_tls.py | 6d9ecac918a0 | 3 methods; `python3 -m unittest test_tts_tls` (no `__main__` guard; imports `BASE, MP3` from test_tts_adapter) |
| tts_adapter.py | 06df8ff64374 | StepAudio 2.5 TTS adapter |
| TTS-ROLLOUT.md | 66272ac572cb | rollout notes |

Verified 2026-12-06: 8/8 + 3/3 OK.

## media-validation — 11 checks, `python3 test_media_validation.py`
Source: `~/workspace/kivastep-media/` (top level).

| File | SHA | Notes |
| --- | --- | --- |
| test_media_validation.py | 1c9179af25e5 | 11 unittest methods |
| media_validation.py | 8d1db3a44694 | media pre-validation |
| MEDIA-ROLLOUT.md | a853cd3ffd80 | rollout notes |

Verified 2026-12-06: 11/11 OK.

## adapter — 18 checks, `python3 test_stepfun_adapter.py`
Source: `~/workspace/kivastep-logs-partial-refresh/` (production-current
adapter).

| File | SHA | Notes |
| --- | --- | --- |
| test_stepfun_adapter.py | 36bb80141ed5 | 18 unittest methods; identical copy in every gateway suite |
| stepfun_adapter.py | 0b842fe211ac | production-current adapter |

Verified 2026-12-06: 18/18 OK.

## budget-catalog — 12 checks, `python3 test_budget_reservation.py`
Source: `~/workspace/kivastep-catalog/`.

| File | SHA | Notes |
| --- | --- | --- |
| test_budget_reservation.py | fb11f34060d8 | 12 unittest methods |
| gateway.py | 99f18d7d1e38 | model-catalog UI era |
| ledger.py | 1dfe4594dbfc | |
| stepfun_adapter.py | 18d4159e7034 | |
| panel_analytics.py | 667b3de83a01 | |

Verified 2026-12-06: 12/12 OK.

## budget-holdcap — 19 checks, `python3 test_budget_reservation.py`
Source: `~/workspace/kivastep-holdcap/`.

| File | SHA | Notes |
| --- | --- | --- |
| test_budget_reservation.py | f6fc66295df4 | 19 unittest methods |
| gateway.py | a4872f163e86 | hold-cap 100k era |
| ledger.py | 1dfe4594dbfc | same as budget-catalog |
| stepfun_adapter.py | 18d4159e7034 | same as budget-catalog |
| panel_analytics.py | 667b3de83a01 | same as budget-catalog |
| bigmock.py | b6ff8ccde7b5 | mock upstream |

**Known: 16/19 pass (verified 2026-12-06: 2 failures + 1 error).**
Pre-existing drift, not a packaging bug: `MODEL_CATALOG` 3-tuple vs
the test's 2-tuple unpack, and `MAX_HOLD_CREDITS=100000` capping
media estimates (one failure is `100000 != 14681344`). CI runs this
suite with `continue-on-error: true`.

## holdcap-200k — 5 checks, `python3 test_holdcap_200k.py`
Source: `~/workspace/kivastep-holdcap-200k/isolated-new/` (flat copy).

| File | SHA | Notes |
| --- | --- | --- |
| test_holdcap_200k.py | 96e2f8469bf4 | 5 unittest methods |
| gateway.py | 868f4f3914ea | deployed hold-cap 200k gateway |
| ledger.py | 3f4538d2b828 | |
| stepfun_adapter.py | f08a9a94cddc | |
| messages_usage.py | 091ac771558a | |
| model_catalog_view.py | 6b2a6c84b8b6 | |
| panel_analytics.py | a16c36d5f471 | |

Verified 2026-12-06: 5/5 OK.

## key-encrypted — 30 checks, `python3 test_key_encrypted.py`
Source: `~/workspace/kivastep-key-plaintext/` (post-encryption snapshot).

| File | SHA | Notes |
| --- | --- | --- |
| test_key_encrypted.py | a526515f5c8a | 30 unittest methods |
| gateway.py | 558d7a532c85 | encryption-deploy gateway |
| ledger.py | 3125663c9be0 | AES-256-GCM Key storage |
| stepfun_adapter.py | 77e25592d926 | |
| messages_usage.py | 091ac771558a | |
| model_catalog_view.py | 6b2a6c84b8b6 | |
| panel_analytics.py | a16c36d5f471 | |

Needs `cryptography` (AESGCM). Verified 2026-12-06: 30/30 OK.

## key-plaintext — 25 checks, HISTORICAL, not run in CI
Same 6 code files as `key-encrypted/` (byte-identical) plus
`test_key_plaintext.py` (`6d92de11a91d`). See
`tests/key-plaintext/README.md`. Observed 2026-12-06: 0 passed
(10 LedgerTests error with `key_encryption_unavailable`, 15 HttpTests
never start — `setUpClass` fails on the missing production key path).

## legacy-fix — T1/T2/T3 + boot smoke, `bash run.sh`
Source: `~/workspace/kivastep-legacy-fix/`.

| File | SHA | Notes |
| --- | --- | --- |
| test_legacy_fix.py | d9868d74445a | takes `<ledger_dir> <db_dir>`; T1/T2/T3 gate, T4 report-only |
| boot_test.py | 63052c8144dd | takes `<gateway_dir> <port>`; healthz/admin/no-Key-401 |
| run.sh | 382519089c5a | **new in packaging**: fixed must pass, orig T1 must fail (bug repro), boot smoke on port 18781 |
| README.md | 2b4b0944783a | original write-up (Dot 18:22 fix) |
| isolated/gateway.py | 234530df1f1d | fixed snapshot |
| isolated/ledger.py | d5a5acf27cbd | the fix: legacy backfill `WHERE deleted=0` |
| isolated/messages_usage.py | 091ac771558a | |
| isolated/model_catalog_view.py | f83e1edd5d14 | |
| isolated/panel_analytics.py | 667b3de83a01 | |
| isolated/stepfun_adapter.py | f083ac581f03 | |
| isolated/test_stepfun_adapter.py | 36bb80141ed5 | |
| isolated_orig/gateway.py | 234530df1f1d | same as fixed |
| isolated_orig/ledger.py | 2a6d7515660c | pre-fix ledger (T1 fails) |
| isolated_orig/messages_usage.py | 091ac771558a | |
| isolated_orig/model_catalog_view.py | f83e1edd5d14 | |
| isolated_orig/panel_analytics.py | 667b3de83a01 | |
| isolated_orig/stepfun_adapter.py | f083ac581f03 | |
| isolated_orig/test_stepfun_adapter.py | 36bb80141ed5 | |

Verified 2026-12-06 via `run.sh`: fixed T1/T2/T3 ALL PASS, original
T1 FAIL (bug reproduced), boot smoke 5/5 ALL PASS.

## legacy-live-fix — 153 checkpoints, run the 4 `test_*.py` files
Source: `~/workspace/kivastep-legacy-live-fix/`. No `.sqlite` files
(the source dir's `prod-copy*.sqlite` were deliberately not packaged).

| File | SHA | Notes |
| --- | --- | --- |
| test_legacy_live_fix.py | 14e21aa082b0 | 22 checks |
| test_atomicity_breakpoint.py | e67e8396c32f | 45 checks |
| test_migration_rollback.py | f8312a173770 | 21 checks |
| test_rotation_delete.py | 644808ca9cd1 | 65 checks |
| ledger.py | 7673aa90cfcf | fixed ledger |
| ledger_orig.py | d31312c39d7d | pre-live-fix ledger |
| ledger_prefix.py | c0a1a1859e49 | prod c0a1a185, unfixed (prefix state) |
| README.md | cd2e6d525c06 | original write-up |

Each test loads `ledger.py` / `ledger_orig.py` / `ledger_prefix.py`
from its own directory via importlib. Verified 2026-12-06:
22/22 + 45/45 + 21/21 + 65/65 = **153/153**.
