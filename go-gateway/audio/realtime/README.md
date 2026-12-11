# Isolated realtime manual round

This package is protocol logic only. It has no listener, URL override, dialer,
credentials, production switch, or shared ledger writes. It cannot open a realtime
route. Feed it complete text WebSocket messages from a serialized event loop.

- Authenticate and acquire the shared slot in the embedding relay, before
  switching protocols. The first event must be a VAD-off session.update.
- Buffer PCM append / commit events. Acknowledged durable reservation is the only
  way to obtain their outbound plan, once and in order. The relay still needs a
  durable dispatch gate; never replay an uncertain write or reserve.
- The PCM format is 24 kHz mono PCM16; byte-count arithmetic computes the
  ceiling-to-token hold without floating-point drift. Declared output tokens
  size only the hold and are not a verified upstream limit.
- Only a completed response.done with coherent exact usage yields a settled
  decision: flat uncached input 13, cached input 3 and output 90. The 119 / 112 /
  12 vector costs 1,507 Credits. Cancel, peer loss, error or unavailable usage
  produce unknown, not a calculated zero. The relay must persist each terminal
  decision once, then acknowledge settlement. No raw upstream error is kept.
- This fixture bounds total buffered JSON and frame count in addition to the
  legacy audio caps; it rejects newline-bearing base64 and inconsistent
  top-level/nested output limits. These are conservative isolation differences,
  not a production policy change.
- Missing here: WebSocket handshake, masking/fragmentation, transport idle
  handling, TLS, durable admission/finalization wiring, and a sanitized
  loopback transport test. None of that was demonstrated by these unit tests.
  Keep production off while the upstream enforceable output bound is unresolved.

Pinned source: KivaStep 085e09a, realtime_route.py and realtime_usage.py.
Run from go-gateway: go test -race -count=1 ./audio/realtime
