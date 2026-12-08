# Phase 4C: synthetic request evidence and manual release

Base: Phase 4B `0b82195`. This is still the isolated, checksum-pinned
stateproof module. No gateway registration, runtime command, endpoint,
schema migration, production file access, network/model call, or data
transfer is added. Do not point it at a production SQLite file.

## Repository writer inventory

| Repository producer / writer | Current state and ownership |
|---|---|
| Python `Handler.chat/messages` and audio paths; `RealtimeSession` | Python admission/reserve/finish, cached-use companion row, timing JSON (including Messages diagnostics), client/reasoning fields, numeric use and timing. The latter two request fields are written at reserve. `finish` owns terminal status and optional cache rows; an already-terminal row is not rewritten. Existing proof pieces remain authoritative only on their synthetic path. |
| `Handler.chat/messages` follow-up | `record_io_timing` is a nullable patch, potentially *after* finish. Chat signal handling calls frame logging after the terminal ledger transition; no cross-transaction atomicity between these two writes is claimed. |
| `_probe_start/_probe_finish` for Chat and Messages | Only Python obtains/authenticates quota snapshots, assigns probe statuses and computes differences. `settled_credits_in_window` is a lookback; `record_probe` replaces the snapshot, independently of the finish write. This phase does not fetch quota or use observed evidence to price or charge. |
| Admin panel `release` | Verified admin/CSRF/Origin in Python, write in `Ledger.release` only for unknown rows, plus release audit in one transaction; no learned auto-approval rule. |
| Admin/member operations and startup `Ledger.__init__` | Ledger writes account state, Key metadata, ciphertext used for Key copy, audit; initialization has schema migrations, legacy backfill, and inflight recovery. A generic Python Ledger instance is **not** a read-only UI access path. The proof's isolated recovery is not a port of these migrations. |
| `auto_dispose_unknown.py` | Separate writer. The actual deployed `d4e1ba16…` remains unverified against the repository and is a blocker; this phase neither ports it nor reconstructs policy from prior reports. |
| `check_subscription.py`, preview generator, retention/ops | Subscription monitor opens SQLite read-only. Preview generator writes only its own synthetic DB. Inventory external systemd/cron/manual ops and retention on the deploy host before ownership changes; there is no host verification in this phase. |

Upstream credential files and service environment are a separate custody
boundary, not evidence records. No full writer inventory or replacement is
inferred from this source list.

## Evidence invariants

* **I/O timing:** nonnegative nullable integers, including explicit zero.
  One non-NULL value may replace that field, NULL never erases a known one.
  Both omitted/invalid means no SQLite transaction; a missing row is a
  no-op. No status guard because Python observes after settlement as well.
* **Probe:** seven-field *replacement*, not a timing-style patch. An
  omitted field erases the old value; exact replay of all values is
  state-idempotent. Signed counters are typed int64. The optional
  numeric `other_credits` is REAL, including explicit zero; NaN drops
  to NULL, just as Python. Existing Python storage also allows nonfinite
  float infinities; no new public envelope exposing these values is
  implied. The proof's typed float does not model Python's accepted
  boolean-to-numeric coercion for this one field. Status uses the existing `[a-z0-9_]{1,64}` grammar, invalid
  becomes NULL. Unknown request IDs do not create rows.
* **Frame batch:** domain allowlists for frame types and comma-separated
  conflict codes; provider/model identifier grammar remains ASCII
  `[A-Za-z0-9_.:-]{1,160}`; negative numeric usage or timing fields
  become NULL. The row-zero summary is always written, even for zero
  frames. Its timestamp uses the caller clock with Python microsecond/
  millisecond conversion. Appending is all-or-nothing, including the
  summary. PK collisions (even a repeat of the identical batch),
  missing request FK and mandatory timestamp failures roll back the
  full batch. This is not an upsert or last-writer-wins operation.
* **Window:** inclusive lexical UTC start timestamps and strict rowid
  cutoff after the probed request's row, existing exclusion ID and NULL
  handling. Sum is the legacy REAL `credits`, not actual integer
  `consumed`. No correction for earlier-started overlapping requests,
  unknown rows, direct Step Plan traffic, or provider usage delays.
  Never treat this read or a bucket difference as decisive attribution.
* **Manual release:** admin principal only. Exact unknown-to-released
  transition, `consumed=NULL`, countable hold gone, one audit event;
  keeps existing usage, cache and evidence untouched. Missing/inflight/
  settled/already-released are no-ops. Mid-transaction audit failure
  rolls back the transition.

The existing producer bounds remain upstream/framing/observation behavior:
`MAX_FRAME_OBS` only caps collected **text** frames, not usage/error/done
records or total Go proof input. `timing_json` remains owned by `finish`
and at most 512 Unicode characters by current storage policy (not
a promise every caller-provided string is well-formed JSON). The test
plan explicitly checks that Messages diagnostics and cache creation
remain intact when evidence and manual-release writes follow.

## Private API and cutover blockers

Do not expose the proof's database operations, raw SQL, client-supplied
filesystem paths, arbitrary JSON/event text, credentials, or selectable
owner IDs. A reviewed local protocol should carry distinct typed operations
for reserve, terminal finish, timing patch, probe replacement, frame batch,
admin release and bounded reads. Bind writes to the authenticated producer
and reservation lease; admin release needs separately trusted authority.
Pin peer/socket and protocol versions, bound lengths/array counts and queued
work *before* decode (the text frame cap does not suffice), validate
identifiers and sanitize diagnostics. None of these capabilities are
implemented by this stateproof.

Decide write outcomes and replay semantics explicitly: finish/release
conditional updates, probe replacement order, frame duplicate handling and
an acknowledgement lost after durable commit are not interchangeable.
Use an operation receipt/deterministic identity if supporting retries;
do not blindly retry non-idempotent or value-changing operations, invent
an evidence-based debit, or weaken finish durability to await telemetry.
Producers should not mix request text or key lookalikes into ID/label
fields simply because the storage grammar permits them. Verify observability
caps, safe error translation, phase-specific transaction ordering and
read-after-write behavior on the host.

Remaining gates include deployed writer manifest (including the actual
auto-dispose revision, migrations, retention and any other processes),
authorization and writer fencing, validated operational audit/custody paths,
backups, lossless data/cutover and rollback rehearsal. No concurrent
production writers or shadow writes on a real ledger.

## Verify

```sh
go mod verify
CGO_ENABLED=0 go test -count=5 -v ./...
go test -race -count=2 -v ./...
go vet ./...
```

`testdata/evidence_plan.json` replays 36 operations through separately
seeded Go and canonical Python schemas and compares request/cache/frame/
audit/schema snapshots exactly. Independent negative tests verify both Python
error classes and pinned SQLite constraint codes, and show a late failure
does not leave partial rows. Concurrent manual release and injected failed
audit cover one-time durable outcome. No real requests or devices.
