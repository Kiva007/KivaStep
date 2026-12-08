# Phase 4A: isolated Go ledger transaction proof

Base: `45dd607`. This is a **private test module**, not a status writer,
public API, service, deployment option, migration or real billing port.
Neither gateway imports it. Tests create private temp directories with a
fixture marker, a single existing regular `state.sqlite` and synthetic
members and credentials. Do not copy production data into a marked directory.
Python owns the schema, key encryption and all live writes.

## Driver evaluation

* Primary: `modernc.org/sqlite v1.49.1` (Go 1.25, `go.sum`, no CGO on
  the primary proof). The proof checks the Linux/amd64 embedded SQLite
  **3.53.0** source ID `4525003a53a7fc63ca75c59b22c79608659ca12f0131f52c18637f829977f20b`
  at open. The same version keeps the driver's required libc pin, v1.72.0.
  [Upstream go.mod](https://gitlab.com/cznic/sqlite/-/raw/v1.49.1/go.mod);
  [driver release history](https://gitlab.com/cznic/sqlite/-/blob/master/CHANGELOG.md).
  The older v1.39.1/SQLite 3.50.4 preflight was discarded, not proposed as
  a production engine. SQLite's [WAL-reset fix](https://www.sqlite.org/wal.html#the_wal_reset_bug)
  begins at 3.51.3 with selected earlier backports; the new pin is above it.
* The shell Python tests used fixture SQLite **3.53.1**. A preliminary
  test using this environment's system SQLite **3.46.1** also passed
  the initial DELETE-mode transaction suite, but that ABI is not included
  and is not a production recommendation. Production process, actual
  engine/build options, lock behavior, database journal settings, and
  filesystem have not been examined by this module.
* One physical connection per operation. Open existing database in
  read/write mode, foreign keys on and 10 s busy waiting per connection.
  Writes use the driver's `_txlock=immediate`; contention test clutches
  a separate writer before reauth and verifies retry then acquisition on
  release (contrasted with no-wait's SQLITE_BUSY). The configured busy
  timeout is checked directly per connection; it is not a measured minimum
  duration.
  Tests record `sqlite_source_id()`, actual engine compile options, and
  journal mode. The implementation never sets journal mode or synchronous
  pragmas; in a stand-alone WAL fixture it retains WAL. This is not
  a WAL stress, device power-loss, migration, or performance benchmark.
* Runtime and driver each manage transactions: one `sql.Tx` per write,
  bound parameters, rollback on errors/noops, owned connection closed
  on exit. Only the exclusive-owner test explicitly invokes the
  inflight recovery transaction. No production ownership locking.

## Transaction truth table

| Action / fixture | Result |
|---|---|
| Valid live Key with enabled, non-deleted member | Auth returns member id; reservation recertifies that Key and member inside the write transaction |
| Malformed, mismatched, revoked/rotated Key or disabled/deleted member | 401, no row |
| Member and Key would both exceed their budget | 429 `member_budget_exhausted`, no row |
| Member allows, capped Key does not | 429 `key_budget_exhausted`, no row |
| Key cap NULL vs explicit 0 | NULL not capped; zero rejects positive hold |
| Old request Key id NULL | Counts for member, not any Key |
| Rotation | Python performs rotation; Go counts inherited carry only in its own Beijing month; old Keys cannot reserve |
| Month flips while waiting on a writer | Request period remains the pre-lock Beijing sample, stored UTC timestamp comes from inside. This is existing behavior, not a proposed improvement |
| Successful reserve | Exact int64 Credits, exact key id and hash prefix, inflight with NULL debit |
| Finishing inflight with complete valid debit | Exact integer from caller; a debit over hold is recorded in full. Example: 100 reserved, 130 consumed, REAL reporting amount 129.8 |
| Zero debit/zero cache vs unknown debit/missing cache | Explicit 0 survives as integer; omitted stays NULL, with no cache row when missing |
| Release/unknown | Release no debit; unknown keeps hold. Optional unpriced-but-observed tokens/cache only according to existing Python rule |
| Out-of-range terminal debit | Downgrade to unknown; do not guess or debit |
| Already terminal / missing row | Nothing changes; exactly one finish can win |
| WAL supplied by fixture | Remains WAL through read/write; no runtime journal policy change |
| Abort between request update and cache insert | Both changes rolled back |
| Worker dies inside a write after prior hold committed | The committed hold survives, interrupted debit rolls back; explicit recovery sets inflight to unknown, not a debit |

The reserve method is typed and accepts only positive policy-prepared holds
up to the integer budget ceiling; this is not parity for deliberately invalid
internal Python calls. Debit calculation and exact decimal rounding remain
the caller's work. The legacy SQLite REAL column is copied for reporting and
is never used for admission. Candidate stateproof does not carry out Key
rotation, AES-GCM changes, panel operations, probes, evidence, manual release
or automatic attribution. Tests use actual Python admin routines for
rotation/revoke on the temp fixture *between* Go operations. There is no
replacement of the live `auto_dispose_unknown.py`, whose deployed revision
differs from the repository.

## Reproduce

From this module, the Python oracle loads root `ledger.py` plus its existing
dependency (cryptography). Use Go 1.25.5 or compatible and trusted
module/checksum access:

```sh
go mod verify
CGO_ENABLED=0 go test -count=1 -v ./...
go test -race -count=2 -v ./...
go vet ./...
```

Golden comparison runs 31 fixed operations and exact per-field snapshots of
requests, cache rows, audit, members, normalized synthetic Keys and schema
against independently created Python fixtures. Additional tests verify
12 competing reservations (seven admitted, five rejected), a terminal race
(only one of 12 applied), post-lock revocation, clock crossing, lock timeout
and FK settings, cross-runtime crash and restart, and retained journal mode.
Audit queried here is existing admin history; finish/reserve do not invent
new audit lines. The randomized encrypted fixture column is compared only for
presence. Both paths use synthetic data, no external requests and no live
database. Native-host acceptance, production writer inventory, driver and
schema review, exclusive lock fencing, no-loss cutover/rollback and policy
fixtures remain blockers for a state-ownership change.
