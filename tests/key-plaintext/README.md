# key-plaintext — HISTORICAL, not run in CI

This suite is kept for the record only. **It is not run by
`.github/workflows/test.yml`, and it is expected to fail 0/25 if run.**

## What it is

`test_key_plaintext.py` (25 checks) verified the *old* plaintext Key
storage: `Ledger.create_key()` stored the full Key text in the database
(`key_plain` column) and the panel could fetch and re-display it.

## Why it fails now

Encrypted Key storage landed 2026-12-06 02:54 (AES-256-GCM, key file
`/etc/kivastep-prod/key-encryption.key`, production gateway `558d7a53…` /
ledger `3125663c…`). The code snapshot in this directory is that
post-encryption snapshot — the same one as `tests/key-encrypted/`:

- `create_key()` stores only `base64(nonce || ciphertext || tag)`;
  there is no `key_plain` column any more.
- `get_key_plain()` is gone; fetching an old Key returns 404 with
  "此 Key 无法再次复制，请新建或轮换".
- The panel never renders a full Key after creation.

So every plaintext expectation in this test now fails. That is the
intended behaviour change, not a regression — the replacement suite is
`tests/key-encrypted/` (30/30, run in CI).

## Files

- `test_key_plaintext.py` — the historical test (25 checks, 0 pass
  against the current snapshot).
- `gateway.py` / `ledger.py` / `stepfun_adapter.py` /
  `messages_usage.py` / `model_catalog_view.py` / `panel_analytics.py`
  — the post-encryption snapshot (gateway `558d7a53…`, ledger
  `3125663c…`, adapter `77e25592…`), byte-identical to
  `tests/key-encrypted/`.

## If you run it anyway

```bash
cd tests/key-plaintext
python3 test_key_plaintext.py   # expect exit 1, 0 passed — historical
```

Observed against the packaged snapshot (2026-12-06 rebuild): `Ran 10
tests, FAILED (errors=11)`. The 10 `LedgerTests` all error in
`create()` with `key_encryption_unavailable` (the test builds its
`Ledger` without an AEAD key file, and the encrypted ledger refuses
Key creation without one); the 15 `HttpTests` never start because
`setUpClass` fails loading the production-default key path
`/etc/kivastep-prod/key-encryption.key`, which does not exist here
(and must not be created for this test — the failure is the point).
0 passed out of 25 checks.

Do not "fix" this suite by restoring plaintext storage. If plaintext
Key storage is ever wanted again, that is a product decision, not a
test fix.
