# MANIFEST — gateway suites (isolated gateway + mock upstream)

Rebuilt 2026-12-06. Every file below is byte-identical to its source
in `~/workspace/kivastep-*/` except `frame-obs-45s/test_frame_obs_45s.py`
(the documented AEAD-key change). SHAs are sha256, first 12 hex chars.
Run commands use the suite directory as cwd. All suites: mock upstream
on loopback, zero paid requests, no real keys; throwaway credentials
are regenerated on every run.

How the gateway suites assemble the isolated copy (all except
`client-disconnect` / `key-limit`, which use their own layout — see
below): `prod-current/` (or `prod-base/`) is copied to a `/tmp` work
dir, the suite's `gateway.py` / `ledger.py` / `stepfun_adapter.py`
are overlaid, and the upstream URLs are rewritten to the mock.
Each suite also runs its `test_stepfun_adapter.py` (18 tests) as a
subprocess check — reported as a single check inside the suite total.

## log-inout — 143 checks, `python3 test_log_inout.py`, ~12 min
Source: `~/workspace/kivastep-log-inout/`. Mock 8895, gateway 8793,
work `/tmp/kivastep-log-inout`.

| File | SHA | Notes |
| --- | --- | --- |
| test_log_inout.py | 33c82b63d297 | 143 checks; generates its AEAD key with `os.urandom(32)` |
| test_stepfun_adapter.py | 36bb80141ed5 | 18 tests (subprocess check) |
| gateway.py | 16f4ed54aeb4 | new: log in/out timings + budget % + refresh |
| ledger.py | 4dd07e10ace1 | new: `inbound_ms` / `outbound_ms` |
| stepfun_adapter.py | 0b842fe211ac | |
| prod-current/gateway.py | e10936109c80 | production logs-refresh gateway |
| prod-current/ledger.py | 3125663c9be0 | |
| prod-current/stepfun_adapter.py | 0b842fe211ac | |
| prod-current/messages_usage.py | 091ac771558a | |
| prod-current/model_catalog_view.py | 6b2a6c84b8b6 | |
| prod-current/panel_analytics.py | a16c36d5f471 | |

Verification status 2026-12-06: byte-identical to source;
assembled-ISO imports OK; `py_compile` OK. The full ~12 min run was
not repeated in this rebuild — the original verification (143) stands.

## frame-obs-45s — 126 checks, `python3 test_frame_obs_45s.py`, ~12 min
Source: `~/workspace/kivastep-logs-partial-refresh/test_frame_obs_45s.py`
(the 45 s first-event suite). Mock 8893, gateway 8791, work
`/tmp/kivastep-frame-obs`. **Same ports/work dir as `frame-obs/` —
never run the two concurrently.**

| File | SHA | Notes |
| --- | --- | --- |
| test_frame_obs_45s.py | c4ffa490edec | **PACKAGED CHANGE — see below** |
| test_stepfun_adapter.py | 36bb80141ed5 | 18 tests (subprocess check) |
| gateway.py | e10936109c80 | production logs-refresh gateway |
| ledger.py | 3125663c9be0 | |
| stepfun_adapter.py | 0b842fe211ac | |
| prod-current/gateway.py | 558d7a532c85 | pre-refresh base (= source `gateway.py.new-base-558d7a53`) |
| prod-current/ledger.py | 3125663c9be0 | |
| prod-current/stepfun_adapter.py | 0b842fe211ac | |
| prod-current/messages_usage.py | 091ac771558a | |
| prod-current/model_catalog_view.py | 6b2a6c84b8b6 | |
| prod-current/panel_analytics.py | a16c36d5f471 | |

**The one packaged code change in this tree.** The original test read
`BASE/key-encryption-test.key`, a throwaway file that is not shipped
(no `*.key` in the repo). The packaged test sets
`KEY_ENC_FILE = WORK/key-encryption-test.key` and generates the
32-byte AEAD key with `os.urandom(32)` in `gateway_tests()` before
creating the `Ledger` — same approach as `log-inout` and
`client-disconnect`. Everything else in the file is byte-identical to
the source.

Verified 2026-12-06: full run 126/126 (see rebuild report).

## frame-obs — 126 checks, `python3 test_frame_obs.py`, ~12 min
Source: `~/workspace/kivastep-frame-obs/`. Mock 8893, gateway 8791,
work `/tmp/kivastep-frame-obs`. **Same ports/work dir as
`frame-obs-45s/` — never run the two concurrently.**

| File | SHA | Notes |
| --- | --- | --- |
| test_frame_obs.py | 4de9809ff490 | 126 checks (zero-frame placeholder G21–G29, FE scenarios, F11 adapter check) |
| test_stepfun_adapter.py | 36bb80141ed5 | 18 tests (subprocess check) |
| gateway.py | e9fe970da64d | |
| ledger.py | e086b8f23adc | |
| stepfun_adapter.py | 77e25592d926 | |
| prod-current/gateway.py | 600b26e1429e | (also `obs-preview/`'s new gateway) |
| prod-current/ledger.py | d5a5acf27cbd | legacy-fix ledger |
| prod-current/stepfun_adapter.py | f083ac581f03 | |
| prod-current/messages_usage.py | 091ac771558a | |
| prod-current/model_catalog_view.py | f83e1edd5d14 | |
| prod-current/panel_analytics.py | a16c36d5f471 | |
| prod-current/test_stepfun_adapter.py | 36bb80141ed5 | |

Verification status 2026-12-06: byte-identical to source;
assembled-ISO imports OK; `py_compile` OK. The full ~12 min run was
not repeated in this rebuild — the original verification (126) stands.

## obs-preview — 81 checks, `python3 test_frame_obs.py`, ~1 min
Source: `~/workspace/kivastep-obs-preview/`. Mock 8894, gateway 8792,
work `/tmp/kivastep-obs-preview`. Preview gate (P1–P10), no 45 s waits.

| File | SHA | Notes |
| --- | --- | --- |
| test_frame_obs.py | 8d274ea55ba5 | 81 checks (one `check()` sits in a 2-model loop, so 80 source lines report 81 results) |
| test_stepfun_adapter.py | 36bb80141ed5 | 18 tests (subprocess check) |
| gateway.py | 600b26e1429e | preview-gate gateway (also `frame-obs/prod-current/`) |
| ledger.py | 3f4538d2b828 | |
| stepfun_adapter.py | f08a9a94cddc | |
| prod-current/gateway.py | 868f4f3914ea | hold-cap 200k gateway |
| prod-current/ledger.py | 3f4538d2b828 | |
| prod-current/stepfun_adapter.py | f08a9a94cddc | |
| prod-current/messages_usage.py | 091ac771558a | |
| prod-current/model_catalog_view.py | 6b2a6c84b8b6 | |
| prod-current/panel_analytics.py | a16c36d5f471 | |

Verified 2026-12-06: **81/81 OK**. (The earlier 79/81 on the
high-spec machine was the key-encryption variant of this test in
`kivastep-logs-partial-refresh/`; P8/P10 there were unrelated to the
change under test.)

## probe — 22 + 12 checks, ~2 min
Source: `~/workspace/kivastep-probe/`. `test_probe.py`: mock 8891,
gateway 8789, work `/tmp/kivastep-probe`. `test_other_window.py`:
mock 8892, gateway 8790, work `/tmp/kivastep-probe-window`.
**`tests/probe/isolated/` is rebuilt from `prod-base/` on every run
and is gitignored — never commit it.**

| File | SHA | Notes |
| --- | --- | --- |
| test_probe.py | dbfdb2d0cbfa | 22 checks; `ISO = BASE/isolated`, rebuilt from `prod-base/` each run |
| test_other_window.py | 224d64793a63 | 12 checks; own ISO under its work dir |
| prod-base/gateway.py | 181ef121af96 | merge-era base (25201f2) |
| prod-base/ledger.py | 0ab2b33aeecb | |
| prod-base/stepfun_adapter.py | f083ac581f03 | |
| prod-base/messages_usage.py | 091ac771558a | |
| prod-base/model_catalog_view.py | f83e1edd5d14 | |
| prod-base/panel_analytics.py | 667b3de83a01 | |

Verified 2026-12-06: **22/22 + 12/12 OK**.

## client-disconnect — 15 checks, `python3 test_client_disconnect_settle.py`, ~1 min
Source: `~/workspace/kivastep-client-disconnect-settle/`. Mock 8897,
gateway 8795, work `/tmp/kivastep-cd-settle`. `iso/` is copied to the
work dir (not `prod-base/`, which is not packaged).

| File | SHA | Notes |
| --- | --- | --- |
| test_client_disconnect_settle.py | 6c4aa90c638f | 15 checks; AEAD key via `secrets.token_bytes(32)` |
| iso/gateway.py | f86b43e45188 | |
| iso/ledger.py | 3125663c9be0 | |
| iso/stepfun_adapter.py | 0b842fe211ac | |
| iso/messages_usage.py | 091ac771558a | |
| iso/model_catalog_view.py | 6b2a6c84b8b6 | |
| iso/panel_analytics.py | a16c36d5f471 | |

Verified 2026-12-06: **15/15 OK**.

## key-limit — 44 checks, `bash run.sh`, ~10 s
Source: `~/workspace/kivastep-key-limit/`. Mock 18780, gateway 18779,
work `/tmp/kivastep-key-limit-iso`. `prod-copy/` was deliberately not
packaged (the test never references it, and it contained
`check_subscription.py` with a production absolute path).

| File | SHA | Notes |
| --- | --- | --- |
| test_key_limit.py | b76111b47ba3 | 44 checks; reads the ISO DB directly |
| keylimit_mock.py | 4889e2f512bc | mock upstream (chat completions only) |
| run.sh | 6409abf36a74 | **new in packaging**: same setup as the original `setup_iso.sh` but as the current user (no `sudo -u kivastep-b1`, no `chown`); fresh throwaway credentials, starts mock + gateway, waits for ready/healthz, runs the 44 checks, kills both by PID via trap |
| iso/gateway.py | 14288c29cadc | deployed key-limit gateway |
| iso/ledger.py | 61e8ffb039a3 | |
| iso/stepfun_adapter.py | a2cece7d6b51 | |
| iso/messages_usage.py | 091ac771558a | |
| iso/model_catalog_view.py | 6b2a6c84b8b6 | |
| iso/panel_analytics.py | a16c36d5f471 | |

Needs a Python with `cryptography` for the gateway process
(`PYTHON=/path/to/python bash run.sh` to override; CI installs it
via pip). Verified 2026-12-06: **44/44 OK**.
