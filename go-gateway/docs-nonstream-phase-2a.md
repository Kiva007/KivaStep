# Phase 2A: nonstream Chat transport, isolated candidate only

Base: ea72b94a5429959ae6b071126b12b052837078ab (Phase 1c). This patch does
not change the existing Phase 1 live gate or introduce a production CLI/env
selector for nonstream. The separately typed GoNonstreamCanary has its own
default-off marker and stable-member scope and is injectable by the isolated
harness only. Scope is nonstream Chat Completions on Step-5/Preview. Flash,
Messages, audio, realtime, ledger, auto-dispose jobs and panel are untouched.

## Operation

The phase 1 v2 Chat SSE handshake is preserved. Nonstream explicitly
negotiates a different, same-UID authenticated Unix handshake (v3) before
the Key or prompt can cross the channel. Only the v3 start with operation
chat_nonstream qualifies; a v2 worker fails closed without receiving the Key
or dispatching. The fixed official Step Plan origin, system CA/hostname
verification, one POST, no proxy/redirect/retry and no-charge test fixture
rules remain exactly as before.

The Go deadline of **110 seconds** is absolute from initiating the upstream
HTTP operation, across DNS, connect, TLS, headers and the whole response
entity. Go defers full response delivery until HTTP framing is complete and
limits raw JSON bytes to 1 MiB. A separate internal header observation is
used for timings, not forwarded to the public client. Python applies its
existing JSON text/data interpretation (including top-level object check),
usage observation, settlement, HTTP serialization and existing concurrency
release. It emits no public success headers before settling. A released
4xx/5xx keeps its existing release classification; neither timeout nor
absent usage is inferred as zero. Python's already-resolved Key is retained
on that request for both probes and Go inference, even across rotation.

Intentional stricter transport check: legacy Python http.client.read(amt)
may return a syntactically complete JSON object even when EOF violates the
declared Content-Length, which the old route could settle. Go requires
complete HTTP framing. A short Content-Length or missing final chunk will
stay unknown/upstream_bad_response, not be billed from a partial response.
Close-delimited complete valid JSON remains valid. A declared response over
1 MiB may be rejected as upstream_bad_response without waiting for its body;
it cannot be admitted as a complete JSON result.

Synthetic side-by-side evidence (one origin POST per route):

| Case | Python legacy | Go transport candidate |
|---|---|---|
| Complete-looking JSON, advertised Content-Length 25 bytes larger | HTTP 200; settled, complete_usage, 394 Credits; observer called once | HTTP 502; unknown, upstream_bad_response, no debit; observer never called |
| Non-JSON prefix on EOF or missing terminating HTTP chunk | HTTP 502; unknown, upstream_bad_response, no debit | Same outcome |
| Slow headers followed by a slow body (each within budget, sum above it) | HTTP 502; unknown, upstream_timeout, no debit | Same outcome |

The first row is a policy difference, not parity. Review it with the
release owner and target-machine reviewer; no nonstream production enabling
is part of this patch. Measure the exact public Nginx/edge budget separately
from the 110-second upstream deadline (Python probe and ledger work remain
outside it).

## Verified offline, target-machine gates pending

- TLS fixture compares HTTP output and real temporary Python SQLite ledger,
  with one origin POST per admitted request, slow header/body, dribbled
  body despite successful headers, oversize (known and close-delimited),
  invalid JSON/array, missing usage, HTTP 400/500/307, EOF framing, and
  definitive completion before the public reply. Separate cases verify key
  rotation, one concurrency slot, release after timeout, marker off, and
  fail-closed v2 worker handshake.
- A separate timeout test forces a TCP peer to accept but never perform
  TLS; the absolute deadline bounds it. Tests compress the 110-second
  production limit to milliseconds. They do not issue real upstream calls.
- Native Unix + target systemd/Nginx remain separate gates. On the target
  isolate Nginx to fixture Python/temp ledger and fixture TLS origin.
  Use no live Key. The native v3 fixture identifies itself separately,
  even from real v3. Recheck path, slot closure, no replay and phase-1
  v2 continuing unaffected before considering an independent production
  nonstream selector. Do not replace an existing Phase 1 live rollout
  artifact with this branch until independently reviewed.

Native v3 fixture (Linux):

    (cd go-gateway && go test -c -o /tmp/kivastep-go-wire-2a ./chat)
    KIVASTEP_TEST_GO_V3_FIXTURE=/tmp/kivastep-go-wire-2a python -m unittest -v test_go_chat_nonstream

Sandbox protocol/ledger fixture (no native Unix claims):

    KIVASTEP_TEST_GO_WORKER=/tmp/kivastep-go-wire-2a KIVASTEP_TEST_GO_IPC=tcp-fixture \
      python -m unittest discover -v

Nonstream fixture env above is test-only; there is no corresponding
production enablement knob in Phase 2A.
