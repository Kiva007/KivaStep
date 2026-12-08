# Go gateway migration: isolated chat SSE slice

Baseline: KivaStep 8b31dae41e5177d3086bcbbbd9ff283453a85e3b. This first
executable is **not a production gateway**. It uses a literal loopback HTTPS
fake upstream, a fixture identity, and an in-memory ledger to verify transport
and the expected settlement boundary through actual HTTP sockets. It cannot
reach the official model service. Nothing writes to SQLite or charges real Credits.

    cd go-gateway
    go test -count=1 ./...
    go test -race -count=1 ./...
    go vet ./...
    go build ./cmd/kivastep-go-demo

For manual exercise, start a local HTTPS mock with a certificate valid for its
loopback IP and POST handler for `/step_plan/v1/chat/completions`. Then run:

    ./kivastep-go-demo -mock 127.0.0.1:18886 -mock-ca /path/to/mock-ca.pem
    curl -N -H 'Authorization: Bearer kiva-mock-member-token' \
      -H 'Content-Type: application/json' \
      -d '{"model":"step-5","stream":true,"messages":[{"role":"user","content":"fixture"}]}' \
      http://127.0.0.1:18885/step_plan/v1/chat/completions

Inspect `GET /fixture/requests/demo-1` on the loopback demo to see sanitized
fixture-only accounting evidence. Neither mock route is for production.

Source contract: `gateway.py` reserves before dispatch, filters usage-only
frames only on the downstream leg, and finalizes before writing `[DONE]`.
`stepfun_adapter.py` always requests usage, observes cumulative snapshots,
uses an absolute first-complete-SSE-event gate for Step-5/Preview and a
separate idle read timeout, and never synthesizes completion on EOF. The
test matrix exercises both timeout stages over verified TLS and exactly-one
dispatch/finalization, including client cancellation with explicit cache usage.
Money for the demo is expressed in integer hundredths of a Credit.

Not ported to the demo: real member/Key auth, concurrency slots, media,
nonstreaming, probes, SQLite, the panel, or production routes. The demo hold
estimate is not an exact wire-byte compatibility contract. The Flash HTTP
header timeout is a total header wait in this demo rather than Python's
legacy per-read inactivity timeout; no exact Flash slow-drip parity is
claimed. Multiline SSE is forwarded as properly prefixed SSE lines; this
is an intentional difference from the Python rewrapping behavior in the
demo only. The first production candidate will use Go as a transport worker
behind Python, not this standalone fixture accounting or HTTP listener.

## Phase 1b: Python remains the only ledger owner

The production-shape **offline** route is Python HTTP ingress →
`stepfun_worker.py` → a private Unix socket → Go `kivastep-transport-demo` →
verified **loopback** TLS fixture. The worker transports SSE data fields; it
has no ledger, pricing, probe or auth responsibility. Python still validates,
reserves, uses its existing Observation, writes the existing SQLite schema,
filters usage-only frames, and commits known terminal usage before writing
`[DONE]`. Only the injected one-member Step-5/Preview SSE cohort uses it.
The default/CLI gateway does not enable the injection, and the worker cannot
select an official origin. There are no new SQL migrations.

Protocol v1 is one AF_UNIX connection per admitted request, restricted to a
same-effective-UID private directory (0700) and same-UID socket/peer. The
record envelope is a type byte plus big-endian uint32 byte length. Bounded
Start JSON carries version, model, and the already-shaped request body, never
credentials. Headers and HTTP-failure metadata carry status and a sanitized
request ID. One Next asks for one bounded Data frame (raw SSE data payload),
End (clean EOF) or closed-enum Failure. Unexpected IPC EOF, malformed IPC, and
socket unavailability are `go_worker_ipc_failure`, not upstream EOF, upstream
timeout or downstream cancellation. Socket close cancels a blocked Go
header/stream read. No retry or fallback once the worker path is selected.

Build and exercise the end-to-end stack on Linux with Unix sockets:

    cd go-gateway
    go build -trimpath -o /tmp/kivastep-transport-demo ./cmd/kivastep-transport-demo
    cd ..
    KIVASTEP_TEST_GO_WORKER=/tmp/kivastep-transport-demo python -m unittest -v test_go_chat_worker

Requires OpenSSL for one temp self-signed loopback certificate. Sends only
synthetic fixture traffic, runs both transports against the same local
fixture shapes (separate calls/database states, not duplicated paid requests),
and exercises the real Python HTTP handler and SQLite ledger. The standalone
worker is not a public HTTP server. The worker requires an existing same-UID
0700 directory and refuses to unlink/replace an existing socket on startup.

If the test runner forbids creating AF_UNIX sockets, still verify the
algorithm, wire protocol and ledger through the isolated test-only listener:

    cd go-gateway
    go test -c -o /tmp/kivastep-go-wire-fixture ./chat
    cd ..
    KIVASTEP_TEST_GO_IPC=tcp-fixture KIVASTEP_TEST_GO_WORKER=/tmp/kivastep-go-wire-fixture \
      python -m unittest -v test_go_chat_worker

That TCP mode exists **only** in the test binary and temporarily bypasses the
Python Unix admission helper to inject a socket. It is not a fallback or a
production mode. It does not validate real Unix socket permissions, peer
identity, systemd or Nginx. Do not combine it with real user or provider keys.

### Gate for a production candidate (not implemented in this patch)

1. Add a dedicated official constructor selecting **only**
   `https://api.stepfun.com/step_plan/v1/chat/completions`, with ordinary system
   CA + hostname verification, no redirects, no explicit proxy or direct-pay
   fallback. Keep the fixture constructor physically separate.
2. Resolve the official key **once** in Python at this reservation and use
   the same key for its quota probes and the worker's inference (including
   rotation while requests are in flight). For example, pass the ephemeral
   resolved key in an authenticated dedicated AF_UNIX Start field: keep it
   in memory only, never env, command line, persistent logs or diagnostics.
   Two independently read or cached key files can make accounting evidence
   refer to the wrong account; don't use that arrangement.
3. Add a default-off gate that snapshots routing at admission and allowlists
   only a dedicated test identity for Step-5/Preview SSE. Keep Flash and
   any nonchat/nonstreaming route on Python. A gate flip affects new
   admissions only; lost IPC after dispatch is not permission to replay.
4. Prove same-UID Unix ownership/peer checks, no secret leakage, and HTTP
   status/timeout/SSE/ledger parity on the deploy host with real Nginx,
   an isolated ledger and TLS local mock. Verify real probe/key read
   agreement using separate synthetic key identities in the fixture before
   requesting natural limited production samples.
5. Ship a private worker service with startup/socket readiness and pinned
   SHA; do not expose a new public route. Begin with worker running and gate
   off, drain extant streams when changing gate or replacing the worker,
   and do not replace the Python ledger or restore a stale SQLite snapshot
   as routine rollback. Follow up on the first naturally completed and any
   naturally failed canary with request/dispatch/settlement counts.
