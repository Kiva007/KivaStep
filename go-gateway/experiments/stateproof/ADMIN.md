# Phase 4B: synthetic administrative transactions and credential formats

Base: Phase 4A `c736c185`. This module still has no gateway import,
listener, registration, endpoint, service, UI, migration, or access to a
production state path/credential. Only a privately marked, existing fixture
database is accepted by Phase 4A's opener. All Keys, passwords and AEAD
material are synthetic. The production gateway and job files are unchanged.

## Validation boundaries

* Python remains the authority for selecting an authenticated administrator
  or member principal, HTTP method, Origin, CSRF, cookie/session and form ID
  syntax. This proof accepts typed operations on a private preauthorized
  principal, not user-supplied role flags. Empty and mixed principals cannot
  acquire admin scope. Member mutations re-check the acting member still
  exists, is enabled and not deleted **inside** the transaction. A request
  whose earlier session check races retirement therefore fails closed in
  this proof. Do not treat that concurrency edge as exact source parity.
* AES-256-GCM uses Go stdlib, a fresh random 12-byte nonce and a 16-byte tag;
  storage is standard Base64 of `nonce || ciphertext || tag`, no AAD, exactly
  the Python-issued format. Only an externally supplied 32-byte key is
  allowed. Missing/wrong key never causes plaintext fallback; with no cipher,
  hash-only authentication continues but encrypted copy/create fail.
  Authentication uses SHA-256 Key hashes only. The candidate never reads or
  writes `key_plain`. Copy returns one decrypted string only after owner check;
  no cache, plaintext file, audit contents, or debug logs. Errors are collapsed
  to fixed safe messages rather than passing driver text/arguments through.
  Temporary mutable buffers are best-effort cleared, not a guarantee of
  zeroing immutable Go strings, the process heap, or crash dumps.
* Canonical panel password format is
  `pbkdf2_sha256$200000$<32 lowercase hex salt>$<64 lowercase hex digest>`
  (16 random salt bytes, SHA-256, 200,000 iterations, 32-byte digest).
  Go compares derived bytes in constant time for valid records. Reader
  intentionally fails closed on noncanonical stored formats (historical
  Python can parse other iteration values or salt widths); strict Base64 also
  rejects noncanonical pad bits. These choices are not parity claims for
  hand-edited or legacy alternate credential records. Before adoption, check
  only aggregate algorithm/iteration/length bucket counts, never actual
  hashes, salts, ciphertext or credentials.

## State behavior

| Case | Behavior |
|---|---|
| Member creation, panel login setup/reset | Only admin; new member + initial Key + audit atomic; name validation at creation, no existing member rename invented |
| Credit and concurrency updates, member enable/disable | Admin only, preserving exact integer budgets and existing UTC audit |
| Member deletes | Tombstone, all Keys disabled, caller history remains; active owner cannot subsequently act |
| Key create/name/budget | Admin or active owner, 1–64 Unicode code points after trim, NULL cap and explicit 0 kept distinct |
| Key revoke/enable | Revocation is idempotent, audit once on actual change; bulk enable/disable audited as in Python |
| Key delete/bulk delete | Hard delete with owner check, set `initial_key_deleted` when deleting the matching current member hash; no historical request changes; startup skipped by the existing Python backfill using the marker |
| Authorized copy of disabled/retired Key | If encrypted value exists, old authorized owner/admin behavior is unchanged; revoked Key still fails API authentication. Deleted member cannot act; administrator may copy existing stored ciphertext as before |
| Legacy Key with only hash (or stale plaintext column) | Existing API authentication unchanged; no recoverable copy, fixed `key_unavailable` |
| Member rotation | Admin only; revoke currently live Keys, inherit persisted cap/carry in same transaction using source's finite-cap and current-occupied formula, update member hash, keep old request Key IDs; no new rotation policy |
| Failed write / audit constraint | Whole operation rolled back, issue no credential, expose no SQL/detail |

The first candidate includes per-member delete/update and Key bulk writes,
not bulk *member* actions. Member panel sessions, management listings,
login last-use state, exact HTTP error mapping, credential custody
or administration under load are out of scope. Phase 4A protections
and reconcile/timeout jobs are not changed. This is not a production
migration or an approval to serve account-management endpoints.

## Evidence

```sh
go mod verify
CGO_ENABLED=0 go test -count=5 -v ./...
go test -race -count=2 -v ./...
go vet ./...
```

Paired Python/Go AEAD and PBKDF2 byte vectors prove both sides produce the
same canonical values. Python separately validates database fields emitted by
Go, with random nonces/salts. Synthetic state/audit/history comparisons
execute independently on Python and Go, normalization retaining only
presence of randomized password/cipher fields and legacy plaintext field.
Tests also cover bad tag, alternate/wrong key, malformed hashes, missing
cipher, old hash-only reads byte-identical before/after, ownership denial,
retired copy, API/portal auth separation, transaction reauth, rotation carry,
delete/restart retention, and failures after a partial write (including the
second audited action of a bulk transaction). No raw synthetic credential
was found in the stored fixture DB or normalized comparison snapshots.
No access to an actual credential, actual DB, or external service.
