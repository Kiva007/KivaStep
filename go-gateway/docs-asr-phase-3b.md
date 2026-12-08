# Phase 3B: native ASR transport, isolated candidate only

Based on a4698978cfa03cfd7abf0ad68f26708fe9e26383. No production CLI/env
selector and the live worker does not advertise v7. Only a distinct
synthetic worker accepts the isolated test handshake. Native Unix,
systemd and Nginx HTTPS review are separate gates. No real model call,
deployment, push, audio-chat or Realtime change.

## Contract unchanged

- Exact POST to https://api.stepfun.com/step_plan/v1/audio/asr/sse, with
  verified TLS, never /v1/audio/transcriptions or the direct-pay origin
  route. No redirects, retries, proxy or fallback. The offline worker
  uses an isolated verified loopback origin and the same exact path.
- Existing Python admission validates the authenticated member, canonical
  base64 PCM16 LE (16 kHz, mono), and 60s maximum. The Go worker forwards
  the prepared ASCII JSON bytes exactly after the distinct v7 and same-UID
  Unix handshake, using one resolved provider Key. It does not derive
  sample count or pricing from upstream usage. A stale worker gets
  neither the Key nor audio payload. Key rotation affects the next
  request only; rejected admission produces no origin call or ledger row.
- The worker relays bounded raw upstream lines unchanged on demand.
  Python's original ASR events() keeps 128KiB per line and 2MiB total
  stream limits, original JSON/duplicate/event checks and canonical LF
  downstream framing. CRLF, multidata, blank lines and comments are read
  by that parser, not reinterpreted as Chat or Messages. Clean EOF,
  partial lines/frames, malformed events or invalid done do not settle.
  The first valid transcript.text.done is final; subsequent events
  (even duplicate done) are never consumed or delivered. Python owns
  existing reserve/settlement once before writing done; there is no
  synthetic Chat [DONE].
- Existing ASR 15s socket inactivity after TLS remains per read, before
  and after first SSE, not a total 15s budget. The large JSON upload keeps
  one bounded write window (rather than resetting per TLS record).
  Empty private IPC heartbeat records guard worker liveness without
  changing public stream bytes or shortening the valid idle behavior.
  Target-edge timeouts are separate and not validated by this fixture.

### Exact round-up and caps (local)

| PCM samples | Billed seconds | Reserved and settled once |
|---:|---:|---:|
| 111,999 | 7 | 875 Credits |
| 112,000 | 7 | 875 Credits |
| 112,001 | 8 | 1,000 Credits |
| 960,000 | 60 | 7,500 Credits |
| 960,001 | rejected | no call, no ledger row |

For a successfully settled 112,001-sample row, token counters remain
NULL; timing_json contains samples and billed seconds. Invalid format,
odd-length PCM, noncanonical base64 and oversized public body are
pre-admission rejections; member budget/concurrency are still checked
in Python. Explicit 402/other 4xx/5xx release once without exposing the
origin error body. Before valid terminal, client disconnect, worker death
or upstream failure does not book estimated use. Failure while writing
an already validated terminal does not undo its settlement.

### Explicit conservative framing differences

| Deliberately nonconforming fixture | Legacy Python | Candidate Go + Python |
|---|---|---|
| Conflicting duplicate Content-Length with a valid-looking terminal | HTTP 200, settled 1,000 | HTTP 200 headers already delivered; no events, unknown/upstream_unavailable, no debit |
| HTTP/1.0 combined with chunked transfer encoding | HTTP 200, settled 1,000 | Same candidate outcome as above |

Both are observed differences, **not** equal-path acceptance. Do not
enable v7 without release review. Legal HTTP/1.1 chunking, normal
close-delimited or sized responses, and malformed/partial SSE payloads
use the tested existing parser behavior. Generic bounded HTTP header
collection may also reject unusual inputs at its 1MiB total cap; this
does not shrink the public ASR input or SSE line/stream cap.

## Re-run offline

Native Unix fixture on a Linux isolation host:

    (cd go-gateway && go test -c -o /tmp/kivastep-go-asr-fixture ./chat)
    KIVASTEP_TEST_GO_ASR_FIXTURE=/tmp/kivastep-go-asr-fixture \
      python -m unittest -v test_go_asr_worker

Sandbox protocol+ledger fixture, not native Unix/service evidence:

    KIVASTEP_TEST_GO_WORKER=/tmp/kivastep-go-asr-fixture KIVASTEP_TEST_GO_IPC=tcp-fixture \
      python -m unittest discover -v

Only inert PCM and mock transcripts are used, no real audio/credentials.
