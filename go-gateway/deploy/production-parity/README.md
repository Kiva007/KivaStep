# Whole-gateway equivalence: evidence ledger (not an installation approval)

Python oracle: 085e09a14892805db2cdd11abee9fe71d68c1d9a, gateway.py SHA-256 a4626eb4d01b26759e7244ee30a80e47e001c43024222b3e03a03625c349921a. Go executable fixture: 0c5c046cb4021eb39c0a94862086a024e6f23a6c. These are different programs. A Go function test passing is not a public route test. Incoming public routes have /step_plan prefixed by Nginx; member API upstream is exclusively /step_plan/v1. Nothing here changes production.

| Surface | Current evidence | Required release witness |
| --- | --- | --- |
| Streaming/non-stream Chat and Messages | Route and SQLite synthetic cases, no POST replay, terminal evidence before delivery. Public equivalence not established. | Replay identical synthetic requests via both actual gateways and temporary Nginx. Compare status, auth-before-body, 16MiB boundary, 100s first event/110s nonstream, event ordering and unchanged 15s idle, hold/charge/probe/reason. Include Messages non-stream, stream and media, not just happy paths. |
| ASR/TTS/Audio Chat/Realtime | Isolated accounting paths; Audio Chat and Realtime guarded. | Compare production enabled/disabled semantics before any inference, timings, byte and charset caps, trusted finish ordering, WS cancel/drain and duplicate suppression. Do not enable disabled routes for parity. Check Nginx 10MiB default and 16MiB chat/messages exact matches. |
| GET /v1/models, GET /v1/usage | Both in pinned Python; no entry in candidate executable's request switch. | Paired unauthenticated, disabled-key and valid-member requests, compare model listing, scoped credits/budget holds and canonical JSON shape. No upstream dispatch on auth refusal; no peer data. |
| Admin/member entry, overview, log, keys | Scoped fixture reads and limited writes tested; these are not production UI. | Browser compare Python vs Go through same public-host mapping: login, logout, redirect, navbar, overview/charts, pagination and filtering, dark mode, desktop/mobile. Compare same synthetic account balances, account isolation including HTML attributes and JSON. |
| Key operations and management | /admin/key and /user/key retrieval not in executable's switch, nor logout. Limited writes on /admin/members and /user/keys are not all production actions. | Seed two members + admin. Actions: create, reveal authorized, missing secret, rotate, edit, bulk status and delete, simultaneous budget/slot edits. Compare status/redirect/CSRF policy and each DB/audit mutation; no plaintext in list/log. Validate admin upstream drawer/actions separately without real credentials. |
| Timers/rollback | Writer guard and timer fixtures tested; pre-existing scheduler invocation is distinct. See legacy witness below. | Prove old writer and every actual legacy timer launcher blocked throughout Go ownership, including restart and delayed ticks, not just a stand-in process. During rollback do not enable unfenced disposer if ambiguous evidence persists. No backup database restore or overlap; disabled subscription timer stays disabled. |
| End-to-end switch | Isolated CI and independent target-host evidence are separate categories. | Reserved non-production Nginx + systemd target, one synthetic SQLite, Python → Go → Python; compare rows/audits and exactly one writer, drain before each transition, force rollback and validate current balance. No real credentials, bucket or requests. |

## What the legacy witness proves

On an isolated machine the exact old source was reconstructed from its old repository hash and the operator's patch, SHA-256 verified, and compared with the committed redacted fixture (SHA-256 b22176c58fd8f22f48cc7af0b5b71aa607a14a9c0dc9a5a4c02ab3dce21ebad4). Parsed Python ASTs are identical after removing only the module docstring; comments do not execute. Exact source is not redistributed. Two rows in a private temporary *minimal* SQLite schema are then processed twice: an exclusive timeout is settled at 127 with NULL token counts; an ambiguous dispatch is released despite the Go send_intent record. One release audit, no cache rows. The second is an intentional negative control: the old script must not be allowed to treat absence of old-format evidence as proof of no dispatch after Go ownership. The executable does not by itself prove installation of the outer guard, timer ownership, or full schema equivalence.

Run from the checkout with Python assertions enabled:
```sh
python3 -IB go-gateway/deploy/production-parity/disposer_witness.py
# Optional: operator supplies a private copy of the exact source, never a database.
python3 -IB go-gateway/deploy/production-parity/disposer_witness.py --exact-stdin < "$PRIVATE_ORACLE_SOURCE"
```
No external DB path is accepted. Script stdout reports which source hash it really ran. A green run with exact=false is a redacted-fixture run only. The CI intentionally does not fetch production files.
