# Realtime local WebSocket and temporary SQLite acceptance

This file describes an isolated stateproof handler, not a production endpoint.
It accepts only its exact synthetic member credential and literal loopback peer
and Host. The origin uses the existing fixed Step Plan v9 TLS/HTTP upgrade
against a supplied literal loopback address and fixture-only certificate
pool. Its provider credential is compiled-in synthetic data. There is no
configuration flag, deployed route, real inference, checkout, or bill.

Run with Go 1.26.10 on the isolated host:

    cd go-gateway/experiments/stateproof
    go test -race -count=1 -run '^TestSyntheticRealtimeWSSQLiteSettlement$' -v

The test upgrades a downstream HTTP client, opens one verified local origin
connection, proves coalesced first origin data is retained, exchanges masked
client and unmasked server text, and checks that buffered PCM is forwarded
only after the SQLite hold and one-use send intent commit. One completed
round holds 5,845, then settles 1,507 Credits (119 input, 112 cached, 12
output) before delivering the trusted terminal frame. A lost settlement
acknowledgement closes the connection without claiming success or replaying
the origin operation. Origin loss after audio completion but without a
trusted completion remains unknown; budget rejection yields no row and no
model create at the origin.

Scope: one manual, VAD-off round, capped text and interleaved ping/pong only;
no binary or extension negotiation, no arbitrary conversation items, no
bidirectional production adapter, no parallel tool traffic, no scheduling
or Nginx/systemd acceptance. The test fixture uses hard connection lifetime
and write deadlines, drops untrusted terminal bodies, and finishes before
forwarding the terminal event. Python currently attempts response.done
before recording settlement, so this is a deliberate safer ordering
difference, not exact wire parity. This fixture does not claim an
enforceable upstream output cap. Production remains disabled.
