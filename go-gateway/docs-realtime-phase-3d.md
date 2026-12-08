# Phase 3D: Realtime upstream WSS tunnel, isolation only

Base: Phase 3C `2dc2186c`. No production connector/registration, daemon
option, config flag, new public route, or official request is included. The
existing Python behavior is unchanged when no test candidate is injected.
This is not a decision to offer Realtime and does not change its remote
output limit, billing policy or operational readiness.

## What moved

Go verifies TLS to the selected **literal loopback TLS fixture** against
fixture roots and the connection host, sends one Upgrade with the fixed
subscription request target
`/step_plan/v1/realtime?model=stepaudio-2.5-realtime`, and verifies HTTP/1.1
101, `Connection: Upgrade`, `Upgrade: websocket`, and the random handshake's
`Sec-WebSocket-Accept`. The production authority is `api.stepfun.com`;
the fixture rejects it or any other non-loopback authority. No production
dialer exists here. There is no downgrade, redirect, proxy, replay, fallback
or custom upstream URL for v9. Go uses only its standard library.

On the private socket, v9 verifies same UID and permissions as other
fixtures, negotiates a distinct hello, then receives the exact synthetic
credential resolved once by the Python handler before the public handshake.
The ready header is private. After that, the connection is a raw bidirectional
WebSocket tunnel. Each direction uses a fixed 32 KiB Go buffer and socket
backpressure, not a queue; the 4 KiB Upgrade reader retains post-header data.
Python keeps the existing upstream client-role `WSConnection`: masking,
fragmentation, ping/pong/close, select, bytes and timeouts for message parsing,
rather than a second parser in Go. The same Python method still forwards text
events and ignores binary upstream messages, validates the client and its
events, buffers append/commit before reservation, forwards a single manual
round with VAD off, and owns the ledger. Go does not parse model events or
price anything. Moving the TLS/Upgrade/copying allows later transport changes
without porting WS event or billing rules as part of this patch.

## Acceptance evidence and limits

* Wrong CA or host, wrong or duplicate accept, missing required Upgrade
  headers, negotiation of a non-requested extension/protocol, redirects,
  oversized headers, a silent origin, an unsupported private protocol, and
  a nonfixture secret all fail before model events. A close of the private
  peer during Upgrade cancels the blocked origin. Exact per-phase TCP/TLS/
  request write/headers timeout shape; the normal 15-second OS bounds are
  scaled to 350 ms for deterministic mock tests. The Go path intentionally
  adds a total 64 KiB Upgrade-header bound. The baseline accepts some
  malformed 101 headers (including absent Upgrade); the candidate rejects
  them. TLS/connect failures in the baseline can propagate raw socket/SSL
  exceptions; the v9 handshake reports Python's existing unavailable event.
* Paired raw traffic tests coalesce HTTP 101 and a WebSocket frame in one
  write, fragment text across a UTF-8 boundary, interleave ping/pong, include
  a malformed masked server frame, binary, half-reads, and a normal close.
  They verify exact session/tool/append/commit/create order, VAD/voice/multi-
  round restrictions, the current PCM/Base64 limits, non-inference on
  rejection, and one upstream operation and one ledger outcome where a round
  qualifies for reservation. Smaller declared output is still a hold estimate
  only. The 7.008-second fixture, max_output_tokens 256, holds 28,435
  (exactly 7.000s would hold 28,422). The complete 119 input / 112 cached /
  12 output fixtures settle at (119−112)×13 +112×3 +12×90 = **1,507**.
* `audio.done`, missing or invalid usage, cancelled status, backend close,
  downstream client disconnect before trusted completion, and the existing
  session timeout are not a debit. Cancellation before a late completed done
  remains unknown. One completed done before later done/cancelled settles
  only once. Session and cancellation policy, probe behavior and automatic
  disposition jobs did not change. The old initial client-read timeout is
  not a new global idle timer; the relay preserves the existing session clock.
* The Python baseline **attempts to send `response.done` before settlement**,
  not the other way around. A failed send after observing trusted completion
  still settles once via `finally`; both routes were instrumented to prove
  `inflight/no debit` at the attempted DONE and `settled/1,507` at the
  attempted settlement event, with neither delivered in that failure fixture.
  Settle-before-terminal-write would be a separate behavior change needing
  review. Output delivered before a hypothetical process crash is not covered
  by this existing finally guard. No new Realtime policy is inferred here.
* Once the ready ack switches to raw bytes, worker death/failure appears to
  Python as upstream-side close, like the ordinary closed upstream socket;
  there is no end-of-tunnel status channel. This yields the existing no-done/
  trusted-done resolution rather than a distinct IPC classifier. Deployment
  review must decide whether this is sufficient. TLS record scheduling from
  the raw tunnel may differ; Python framing/limits are not reimplemented and
  no public performance or security parity beyond paired fixtures is claimed.
  Normal TLS/Upgrade only is proven; real Step Plan output limit and service
  behavior were not tested.

## Run the deploy-host isolation suite

```sh
(cd go-gateway && go test -race -count=2 ./... && go vet ./... \
    && go test -c -o /tmp/ks-realtime-wire ./chat)
KIVASTEP_TEST_GO_REALTIME_FIXTURE=/tmp/ks-realtime-wire \
    python -W error::ResourceWarning -m unittest -v test_go_realtime_worker
```

In the managed coding sandbox, `KIVASTEP_TEST_GO_WORKER=/tmp/ks-realtime-wire
KIVASTEP_TEST_GO_IPC=tcp-fixture` ran the exact same local fixture protocol
across loopback TCP instead of AF_UNIX. This requires native UDS revalidation
on the isolation host and is not systemd/Nginx/public verification. Both test
client and origin are local; no real or paid requests.
