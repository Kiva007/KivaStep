# Isolated gateway entry (not a deployment)

The same JSON-configured `kivastep-gateway` executable supports `standby` (immutable offline snapshot; 503) and `isolated-fixture` (synthetic routes/ledger). No production mode is accepted. The latter uses the unchanged non-root marked private fixture and its two writer leases, loopback TLS origin with its pinned local CA, and fixture-only account/key guard. It must not receive production secrets or data.

From `go-gateway/experiments/stateproof` on the disposable rehearsal host, provision the pinned Python oracle and toolchain as for existing stateproof tests, then run:

```sh
KIVASTEP_LEGACY_LEDGER_FIXTURE=/absolute/path/to/the/pinned-legacy/ledger.py \
  go test -race -count=1 -timeout=5m -v -run '^TestDeployment(IsolatedExecutable|IsolatedConfigRefusesMixedInputs|StandbyExecutable)$'
```

The isolated gate prints one executable digest and runs Chat, Messages, ASR, TTS, Audio Chat, separately Realtime WebSocket, metering/reservations, panel authentication, drain and Python writer fencing on that executable. This is not yet Nginx full-site or current production parity: real provider/auth/probes, durable audio dispatch, actual scheduler/backups/operator workflow, deployed permission closure and integrated same-database rollback remain separate gates.
