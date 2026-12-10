# Isolated Go Chat admission candidate

Scope: Step-5 text Chat SSE, with synthetic credentials, isolated SQLite and
loopback TLS upstream only. This is not the hybrid production worker bundle,
a full Go migration, or permission to install or route real traffic.

## Exact-source controls

Run the normal root and nested Go module race tests, vet and root build using
the pinned CI Go toolchain. In `experiments/stateproof` additionally run
`python3 -I -B testdata/live_chat_hold_oracle.py <085e09a checkout>`.
The latter validates the hashes of all imported baseline sources and
intercepts the upstream transport. Never use a live database or a real Key.

| Case | Expected |
| --- | --- |
| 1,500 Credits, no stream_options | 1,367 held; one dispatch; terminal once |
| 1,500 Credits, empty stream_options | 1,507 estimate; 429; zero rows/dispatch |
| 1,500 Credits, explicit include_usage false | 1,654 estimate; 429; zero rows/dispatch |
| 1,660 Credits, explicit include_usage true | 1,647 held; usage-only event visible |
| 1,500 Credits, exponent 1e-7 | 1,507 estimate; 429; zero rows/dispatch |
| 1,500 Credits, fraction 1.00 | 1,493 held; upstream literal 1.0 |
| Complete mock stream on admitted paths | 394 settled once; [DONE] downstream |
| Bad but well-formed bearer; all/member slots full | 401/429, app body reads 0, no row or upstream |
| Key disabled/revoked while body is in progress | original scope rechecked transactionally; 401, no row or upstream; slot released |
| Lost reservation acknowledgement | no dispatch or replay; durable hold recoverable |
| Lost settlement acknowledgement | at most one debit; no false terminal [DONE] |

SSE upstream always sees include_usage=true; when admitted, only the member
who explicitly opted into usage sees the usage-only SSE frame. Rate is flat.

## Target-host check (separate from CI)

Use an isolated listener, ephemeral SQLite, mock verified TLS, and a temporary
Nginx instance with a loopback-only ingress. No writes to production code,
services, proxy, DB, credentials, canary roster or traffic. Confirm script
safety checks rather than bypassing them. Independently compare direct
HTTP/1.1 and temporary Nginx with production-equivalent request buffering;
report app reads, client status timing, rows and upstream dispatch separately.
A client withholding its body should receive its final pre-body rejection
directly at the Go listener. With Nginx request buffering on, it may first
wait for upload, which is not a reason to change production buffering. Check
the 16 MiB Chat edge separately. Return the exact tested SHA and mock outputs,
never a real ledger or Key. This acceptance does not include full protocol,
panel, memory or single-writer cutover verification.
