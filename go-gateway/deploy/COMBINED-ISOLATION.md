# Combined Go deployment-entry isolation

On an approved disposable Linux VM, as the non-root fixture operator, provision Go 1.26.10, OpenSSH server, Python cryptography, the warmed verified Go module cache, and the exact Python oracle commit `085e09a14892805db2cdd11abee9fe71d68c1d9a`. Prepare the existing disposable-host marker and hostname confirmation described in [restricted SSH isolation](production-parity/DISPOSER-SSH-INTEGRATED.md). Run from the clean exact candidate:

```sh
bash go-gateway/deploy/combined-isolation.sh <exact-candidate-sha> /absolute/path/to/pinned-python
```

The command checks the candidate and oracle, compiles one offline artifact, and reports the same locally built digest in the disposition, executable and Nginx gates. It then runs the restricted SSH legacy callback and Go writer fence on the same synthetic SQLite inode, plus the deployment binary's core route/billing, audio Chat/Realtime, and pinned-Python writer-fencing gates in isolated loopback namespaces. Preserve the exact source SHA, Go version, exit code, local binary digest, and final JSON. Do not assume the locally built artifact byte-matches CI.

This is not production access, a deployable configured upstream, full site Nginx deployment or full cutover, a live timer or sudo closure test. It does not authorize or perform any deployment. No paid requests.

This config-entry Nginx gate requires an installed `nginx` binary and a fixture operator home outside `/tmp` and `/var/tmp`. It adds a third gate to the same command: real Nginx holds and drains Chat SSE and opt-in Realtime, then moves pinned Python → Go config entry → pinned Python without replacing the synthetic SQLite inode. The systemd unit sees a private, digest-verified copy of the single compiled gateway artifact and has loopback only. It verifies blocked new ingress while draining, bidirectional writer exclusion, three Chat settlements of 394 Credits and one Realtime settlement of 1,507 Credits. During the Go phase it uses private synthetic credential files and verifies these additional routes through the same Nginx: Messages (186), ASR (1000), TTS (580) and Audio Chat (2083). All eight settlements occur on the same inode without POST replay. Administrative HTTP and member models/usage are smoke-tested, not compared comprehensively to production and not browser evidence. Only Chat streaming is compared across all three legs. This does not establish production config or production permission closure.

For HTTP APIs, the staged Nginx strips `/step_plan` before proxying to the pinned Python-compatible `/v1/` routes. Large unauthenticated ASR sends are compared on both backends through the same Nginx master: report status per backend and assert zero origin requests and zero ledger changes requiring an exact 401 on each backend. Separate small no-auth requests require 401.

The executable gate also requires one local Go manual disposition witness. Only the marked, provisioned fixture can opt into `/admin/disposition`. The loopback admin action requires existing admin Basic credentials, an exact same-origin form and a startup-bound CSRF token. It accepts a request ID, not an amount, and re-evaluates persisted evidence with the existing writer and rules; `manual_settle`/`manual_release` audit inside the same SQLite transaction. An ambiguous send intent stays pending. No Nginx mapping or production role is added.

The Nginx roundtrip opts into `isolated_activate_dispatch_schema`: a marked, pinned-Python-created state starts without `go_dispatch`, each stable writer lock independently fences startup, and only the Go process under both leases adds the narrow table before readiness. Pinned Python resumes and settles on the same file with the additive table intact. This is still not production activation or permission closure.

The same invocation runs the fixed Step Plan TTS and Realtime transport tests
against same-name TLS loopback servers in a network namespace with no external
network. These are library tests, not proof that the config-entry binary can
select the fixed public origin. The binary's Nginx ASR/TTS requests must have
a durable send intent visible at the mock provider before handling each
request and a finalized row afterwards. The SQLite route tests additionally
require zero provider POSTs on arm failure and one debit after a lost Finish ACK.

The isolated installed entry uses a non-root, loopback-only config, existing marked SQLite and a separate 0700 credentials directory. Under both stable writer locks, it reads the trimmed provider and admin files and exact 32 raw AEAD bytes with no symlinks, external paths, or fallback. This isolated profile remains separate from release mode. An installed-entry end-to-end test requires authorized one-time manual settlement and restart replay.

The exact deployment-entry binary also runs an installed-mode offline preflight
that constructs the fixed Step Plan clients, using only marked rehearsal
credentials. The process does not listen, open the ledger or dispatch any call.
The installed Realtime test uses a different valid member Key for the WebSocket
than the HTTP request and checks that the chosen Key, shared member concurrency
slot and durable settlement are used. The preflight alone does not prove that release serving uses the clients; the Nginx gate below does.

The same executable runs the release-profile offline check, the guarded
resource factory on disposable paths, and the private Unix review gate.
In the Nginx round trip, the Go leg uses the release identity policy,
a new Key issued by the pinned legacy ledger,
and an explicit audio member roster. It requires the canonical public Host
through loopback; a wrong Host or forged forwarded Host is denied. The
public-profile route excludes private manual disposition. All origin
traffic is loopback TLS; the actual release process selects the fixed Step Plan clients.

The Go Nginx leg selects the fixed Step Plan serving factory. The disposable
systemd service has only loopback and a private hosts file resolving the fixed
provider name to 127.0.0.1. Its mock on port 443 verifies SNI and HTTP Host and
presents a local certificate for the fixed name. No URL or address override
is introduced in the provider, and no external request is sent. Live production authorization is unchanged.

The fixed-origin rehearsal also uses the guarded release resource opener and
starts the scoped Unix scheduler in the same Go process. On the same SQLite
inode it settles one pre-seeded synthetic job once, returns a durable receipt
on query/retry, rejects a conflicting retry, and removes the socket before
Python resumes. The operator is the disposable service UID in this proof;
production scheduler identity and activation are not exercised.

## Canonical release-mode witness

The Nginx gate now starts the actual guarded `mode=release` at its fixed loopback
address and fixed filesystem paths. A disposable transient systemd service
masks the host's `/etc`, `/var/lib`, and `/run`, then binds only fixture-owned
directories there. Its network has only loopback; the fixed Step Plan origin
resolves to the local TLS mock. Synthetic root authority and legacy-closure
attestations exist only in that isolated namespace. The same binary supplies
the restricted scheduler client for multipage jobs and retries a deliberately
lost response without a second mutation. At handoff, an already admitted
scheduled job and Realtime complete while both leases are held; private
sockets are gone before Python resumes. The separate manual and scheduled
outcomes are asserted without hiding them inside the eight inference rows.
This does not create, validate or authorize actual production closure markers,
change production permissions, or start Go with any live configuration.
