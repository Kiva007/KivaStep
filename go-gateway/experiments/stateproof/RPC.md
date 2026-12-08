# Phase 4D: synthetic private state RPC v1

Base: `91b5659` (4C). There is no live listener, command, service registration,
configuration flag, gateway import, migration, database/key discovery or
background writer in this patch. The nested stateproof module requires an
explicitly marked synthetic SQLite file. Only exact fixture Keys are
admitted; the capability HMAC key is injected test material, per fixture.
Tests use `net.Pipe`, private Unix sockets where available, or literal
loopback for the Python client and process-crash fixture. No model requests
or production credentials/files.

## Wire and trust boundary

One request per connection, bounded time and 16 in-flight handlers. The
first bytes are the fixed `kivastep/stateproof/offline-only/v1\n` version
hello; the peer must ack this before the client sends fixture credentials.
The magic is **not** authentication. On an actual local socket, verify
both private path/mode and UID before using it. Same UID does not protect
against another untrusted process with that UID; an isolated deployment
identity/authentication design is a release gate, not solved by this hello.
Length-prefixed uint32 network byte order, no zero length, at most 256 KiB.
Strict UTF-8/JSON, unknown fields, invalid numbers/depth, extra values and
duplicate/noncanonical object keys are rejected without echoing data; model
scope is synthetic step-5; frame arrays at most 256 items. A dropped/error
reply is not proof that a transaction did not commit. No contact to an
upstream provider is authorized by any test.

No serialized arbitrary SQL, DB paths, actor admin claims, prompt/body,
model outputs, raw upstream IDs, API response bodies or timing JSON. A
production evidence schema, budget integration, quotas and producer
authorization are out of scope; this subset is narrower than the 4C state
API and cannot service a production gateway unchanged. The 4C evidence
packets are a comparison reference, not work to expose automatically.

## Semantics and ambiguity

| Operation | Authority and outcome |
|---|---|
| `auth` | Active fixture Key; returns member only, no lease or dispatch. |
| `reserve` | Caller generates a new unpredictable 128-bit lowercase-hex operation ID before sending. It is the existing request PK. SQL reauth (the claimed member and same actual Key) precedes checks for old ID and quotas inside `BEGIN IMMEDIATE`. Only a successful **new** commit returns `fresh_dispatch` + lease. Existing ID always refuses `lookup_required`, even if the caller is authorized on a different Key/member. It never grants dispatch twice. |
| `lookup` | Read only: requires same live Key row, member, model and integer hold, no incompatible legacy metadata. A match returns state and the same lease with `committed_no_dispatch`. Mismatch/missing/revoked are non-dispatch; `not_found` is not proof to try inference again. This matches the reservation fields, not a content hash binding any model prompt. |
| `inspect` | Do not present a member Key; use the already-issued row-bound lease. State is read only; returned outcome is always `committed_no_dispatch`. |
| `finish` | Row-bound lease from this authority, existing inflight -> terminal conditional transition. `applied` only on a transition. An already-terminal row responds `lookup_required`; inspect it, never apply a second debit. |
| `timing`, `probe`, `frames` | Row-bound lease. Timing is fill-only for supplied fields; any already-set supplied field aborts the whole patch. Probe is write-once with status present and all previous probe fields unset. Frame batch + summary atomic insert-only, later frame batches cannot replace it. After an ambiguous acknowledgement, call inspect to check expected markers/values or stop; never blindly replay or treat presence as an identity receipt for a competing write. |

Leases are HMAC-SHA-256 over domain/ID/member/durable Key-row identity, not a
member Key, login credential, request-content hash or authorization to
dispatch. They can finish an in-flight request after the member's Key is
revoked without permitting a different Key's claims; the durable request
record outlives the Key row in the legacy schema. The *same* synthetic
sealing authority must be supplied after restart; a different secret cannot
redeem old leases. No key persistence/rotation/custody solution is proposed.
Only the sole trusted state owner may run the RPC; lifespan/restart/epoch,
authorization granularity (leases are capability bearer values), durable
operation receipts and multi-phase dispatch/reconciliation need later design.

The replay contract is intentionally conservative. Once a reservation
possibly commits, neither timeout, EOF, storage failure nor a later lookup
is positive evidence that the provider did or did not receive a call. Only
a received `fresh_dispatch` may be acted on once by a trusted future
caller; the prototype itself never dispatches. Lost ack can cause a stranded
hold even with no upstream attempt, preferable to duplicate dispatch in
this experiment. Finish and evidence return no dispatch signal. Single-writer
semantic assumes no concurrent Python/live writer and no data retirement or
request ID reuse. Do not expose it as an admin cleanup path.

Excluded: member/Key administration, manual release, probe lookback of
other requests, automatic disposition (including actual deployed
`d4e1ba16…`), startup cleanup/migrations, real credential/capability
management, daemon/systemd, routing flags, backups/cutover. The prototype
tests storage and transport/ambiguity only, not a production API.

## Verification

```sh
go mod verify
CGO_ENABLED=0 go test -count=5 -v ./...
go test -race -count=2 -v ./...
go vet ./...
```

Tests prove 12 competing reservations yield exactly one grant and one row;
same member/different Key, different member, wrong payload fields and
mismatched lease cannot see/mutate the target; producing incorrect wire
(version, extra keys, duplicate keys, malformed/truncated, request or
frame count over bounds) does not commit a reservation. A fixture subprocess
exits after commit but before reply for reserve **and** finish: independent
connections see the durable result, a replay yields only lookup_required,
and all lookups/inspects refuse to give dispatch. Repeated/later evidence
cannot overwrite a prior batch. The Python socket fixture tests the same
envelope and numeric/NULL values across supported operations on literal
loopback. The standalone child helper is expected to skip direct testing; it
is run by the crash test. Native Unix tests may skip on policy-restricted
hosts and are required on a deploy isolation host before further design
claims. This stage neither enables traffic nor proves service-runtime
deployment behavior.
