# Isolated runnable Go gateway (Linux)

This is an assembly executable for synthetic rehearsals, **not a deployable replacement of the Python gateway**. It accepts only an explicitly marked private `/tmp/kivastep-stateproof-*` fixture directory, non-root UID, IPv4 loopback bind, verified loopback mock HTTPS, and compiled-in synthetic provider/member credentials. It neither reads production keys nor accepts a provider hostname. Never run it against a real SQLite file. The fixture server's `/healthz` identifies itself as `synthetic-go-fixture`.

From this nested Go module and with the same pinned Python oracle used by the stateproof suite:

```sh
umask 077
go build -o /tmp/kivastep-go-fixture ./cmd/kivastep-go-fixture
dir="$(mktemp -d /tmp/kivastep-stateproof-XXXXXX)"
PYTHONPATH=../../.. PYTHONDONTWRITEBYTECODE=1 python3 testdata/oracle.py seed "$dir"
# Install only your loopback TLS mock's certificate as "$dir/mock-ca.pem" (0600).
/tmp/kivastep-go-fixture -state-dir "$dir" -mock 127.0.0.1:18443 -listen 127.0.0.1:0
```

The binary prints one `READY http://127.0.0.1:PORT` line. Use the synthetic `ksm_fixture_b` key for the initial seeded member. Increase only that synthetic member's 200-Credit seed budget before startup as needed for a larger reservation. The fixture admin login is `admin / kivastep-assembly-fixture`. A real or an unlisted Key is rejected without work reaching the mock. The mock must accept `Bearer synthetic-provider-fixture-not-a-secret` and handle the fixed Step Plan inference and quota paths.

- Chat Completions and Messages share the same global and per-member slot tracker and probe/dispatch/SQLite adapter. Both stream and whole-body handlers are wired.
- Audio Chat (`-audio-chat`) and Realtime (`-realtime`) are separately disabled by default. Enabling either is only for the seeded synthetic roster. Audio Chat shares the ordinary Chat auth, body and slot admission, permits the existing non-streaming MP3-input/text-output policy, reauthenticates before arming a single model call, and records pre/post quota probes in the same terminal transaction. The Realtime aliases accept the existing manual single-audio-round fixture only; the upstream port must implement the loopback Step Plan WebSocket protocol and the method remains closed outside the synthetic key/member pair. The fixture does not assert real provider or full production Realtime parity.
- ASR and TTS share the slot tracker and marked SQLite ledger (normal settlement tested; their admission has not been upgraded to tracked dispatch intent).
- Member/admin panel routes cover the existing limited entry, history and management fixtures; this does not assert public Nginx or browser parity. Panel navigation is directly on the announced loopback address.
- SIGTERM/SIGINT stop new admission and drain admitted requests before releasing both stable locks. The binary takes the same `state.sqlite.lock` as the pinned Python gateway before SQLite opens, then its original Go lock. The legacy standalone disposer is not part of that fencing; stop and guard it separately. The timed disposer is not activated. Responses and omitted product routes are not mounted. Hijacked WebSocket handlers remain tracked after `net/http` shutdown, and the drain deadline cancels their wire I/O before waiting for detached accounting. The executable does not enable realtime or audio product behavior by default. There is no production cutover, packaging, or same-database Nginx/systemd rehearsal.
- The subprocess test validates actual boot, cross-route concurrency, rejected dispatch, four mock upstream routes, panel auth, SSE draining during SIGTERM, same-inode Go restart and exact row/call counts. With `KIVASTEP_LEGACY_LEDGER_FIXTURE` pointing to `ledger.py` in the pinned 085e09a Python checkout, the second test boots the actual pinned Python and Go CLIs, proves mutual startup refusal and persistence of lock/database inodes across Python→Go→Python. That test has no inference requests or systemd/Nginx/timer orchestration. The audio subprocess test checks roster rejection, shared slot, one dispatch per admitted request, final settlement before success, truncated Audio Chat held unknown, and Realtime completing while SIGTERM rejects a subsequent upgrade and keeps the writer leases.

```sh
go test -race -count=1 -run '^TestSyntheticGateway(Executable|FencesPinnedPython|AudioChatRealtimeDrain)$' -v
```
