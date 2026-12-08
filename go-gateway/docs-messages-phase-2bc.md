# Phase 2B/C: native Messages transport, isolated candidate only

Base is 647db9370538cb40b169ab6709a092469c9189d1. This patch does not add
a public selector. Python has separate injectable Messages stream/nonstream
candidate objects, default off. The Linux production binary does **not**
advertise v4/v5. Only the synthetic fixture advertises its distinct v4/v5
handshakes; enabling live Messages requires a new review and change. The
Phase 1 deployment and its artifact should not be replaced by this branch.

## Protocol ownership and billing

- Intended production route is exactly
  https://api.stepfun.com/step_plan/v1/messages, not Chat or direct-pay /v1.
  The synthetic fixture uses verified local TLS and the same path. No
  redirects, proxy, fallback, SDK, usage field injection, or resends.
  v4 streaming and v5 nonstream negotiate distinct versions before the
  per-request credential or prompt crosses private same-UID AF_UNIX. The
  synthetic addresses cannot receive a production handshake. Step-5 and
  Step-3.7-Flash only, matching current MESSAGES_MODELS.
- Go streaming relay reads bounded raw lines and passes exactly the bytes,
  not event names or parsed usage. Python's current messages_sse_frames
  still controls CRLF/multidata/comments/blank lines, terminal recognition,
  malformed/EOF diagnostics, and ordering. A partial line or partial frame
  reaches the existing Python diagnostic path; a timeout or transport
  failure remains transport-level. No synthetic Chat [DONE] marker.
- Python remains sole budget/ledger and diagnostic owner. Explicit zero
  cache is not missing cache; priced usage uses the existing formula,
  nonzero/omitted cache creation or missing cache read stays unpriced and
  unknown. Terminal cumulative input growth with message_stop may settle
  on the final value, not on the sum; nonterminal growth and rollback are
  still disagreements. One caller Key controls admission and one resolved
  **upstream** Key is used by both quota probes and that inference. Tools
  and thinking content are opaque bytes at the transport layer, never logs.
- For nonstream Go carries the bounded complete entity (1 MiB) and Python
  parses the same object, observes and settles before public success.
  Without a complete framing, the observer is not called. The Phase 2A
  short Content-Length policy difference also applies here: fixture
  Legacy = HTTP 200 / settled / message_stop_usage / 180; candidate =
  HTTP 502 / unknown / upstream_bad_response / no debit, zero observer
  calls. This is **not** parity; needs review before a live enable.

## Timings: match actual deployed Messages, not nominal Chat policy

The baseline adapter sets an absolute deadline for response headers
**after** connection/TLS, then restores the full configured
first_event_timeout socket setting. It runs messages_sse_frames with
plain readline. There is neither an absolute complete-event budget after
headers nor a 15-second midstream switch. Go v4 therefore mirrors this:
connect/TLS nominal 15 seconds, header hard deadline after it (100s),
then full 100s idle for every body read, including before the first event.
In particular, a legitimate event can arrive later than 100s from starting
the upstream call. The IPC guard does not impose a hidden tighter gate.
Go v5 keeps the nonstream nominal 110-second whole-response hard deadline.

Offline measured sample, scaled to 400ms stream header/per-read, 200ms
connect, and 350ms nonstream. Elapsed is the Python ledger duration in ms.

| Fixture | Python / Go ms | Public outcome, ledger result |
|---|---:|---|
| 240ms header delay + 240ms first body delay | 484 / 493 | both 200, settled 180 |
| 260ms gap after first frame (>200ms connect setting) | 263 / 263 | both 200, settled 180 |
| Header wait exceeds 400ms | 403 / 403 | both 502, unknown upstream_timeout |
| First body read idle exceeds 400ms (headers already received) | 456 / 449 | both 200 then truncated, unknown upstream_timeout |
| Later body read idle exceeds 400ms | 443 / 445 | both 200 then truncated, unknown upstream_timeout |
| Nonstream header + body exceed total 350ms | 351 / 352 | both 502, unknown upstream_timeout |

Recommendation: On any future transport migration, retain observed
behavior first. Evaluate 100s absolute complete-event and 15s post-first
idle in a separate policy change with native traffic and edge/client
timeouts checked; that stricter profile is deliberately not wired here.

## Re-run offline

Linux target isolation (includes actual Unix restrictions, no live Keys):

    (cd go-gateway && go test -c -o /tmp/kivastep-go-msg-fixture ./chat)
    KIVASTEP_TEST_GO_MESSAGES_FIXTURE=/tmp/kivastep-go-msg-fixture \
      python -m unittest -v test_go_messages_worker

For a sandbox denying Unix socket creation, fixture-only TCP injection
tests the protocol and real temporary Python ledger, but **is not** evidence
of native socket/systemd/Nginx acceptance:

    KIVASTEP_TEST_GO_WORKER=/tmp/kivastep-go-msg-fixture KIVASTEP_TEST_GO_IPC=tcp-fixture \
      python -m unittest discover -v

Repeat target-machine native verification behind an isolated Nginx HTTPS
route, with temporary ledger, service privilege/UID checks, and local TLS
origin, before any rollout review. No billable replay and no proof inferred
from these synthetic timings about the public proxy's own ceiling.
