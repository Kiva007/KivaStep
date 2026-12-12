# Standalone gateway: isolated-host preflight and cutover gates

Use only a disposable guest with no production credentials or production database. This branch probes a GitHub-hosted Ubuntu 24.04 VM: a real PID 1 systemd manager starts two transient non-root units, each in a new loopback-only net namespace. Nginx fronts a synthetic Python HTTP/SQLite stub; both units read the same persisted synthetic DB inode. There is no Go gateway here. A green preflight proves isolated host capability, **not** a completed cutover, host equivalence, or deployment permission. Neither system Nginx nor production services are configured. The checkout and signed distro Nginx package may be fetched before fixture isolation; there is no upstream inference.

## Whole-site proof still required

1. Pin both artifacts and build the full application entry points. Target synthetic state/credentials exclusively. Start the pinned real Python gateway, local TLS and WebSocket mocks, unprivileged Nginx and known timer/disposer entry point under isolated systemd units with shared loopback namespace. Seed via supported operations, capture DB device/inode, accepted request IDs and before-balances. Record limits, Nginx buffering, service start command and process memory under comparable load; never infer target-host results from CI.
2. Hold an SSE, WS and disposition tick. Gracefully block new admissions, assert 503 with no model dispatch; observe both old selections and worker sessions drain. Disable and stop legacy timers, join active task, stop old writer. Two empty observations alone are not fencing. Prove a second writer fails without mutating the DB and a potentially resumed old process cannot write.
3. Start **real single Go service** on current DB; no restore/reseed. Exercise public URL shapes, auth/budgets, probes/prices, deferred terminal frame/accounting, all supported protocols, member/admin views and privacy. Use socket counters and per-ID ledger evidence to verify at most one dispatch/finalization; kill after reserve but before intent, after intent with ambiguous dispatch, and after committed finish before reply. Unknown intent is held, not retried or fabricated as zero.
4. Reverse drain and transfer, with no old-database copy. Simulate a legacy disposition tick encountering unresolved intent before a Python rollback: safe guard must block it **before mutation**, including after process restart. Do not simply run the unmodified Python disposer on ambiguous rows. Bring back Python on the very same DB, compare balances, audit, cache and next valid request; verify no duplicate records or concurrent tasks. Test backup verification collision with a concurrent write; failed backup/verification changes no money and a later retry succeeds.
5. Publish exact SHA, service/PID and timer evidence, same inode both ways, mock POST counts, transitions, failure cases and unverified items. Separate CI, independent isolated target and production evidence. No deployment without owner's approval.

## Staged Python → Go fixture → Python Chat proof

The Python artifact is pinned to `085e09a14892805db2cdd11abee9fe71d68c1d9a`. The workflow must pin a green, common-`state.sqlite.lock` Go fixture commit (do not point it to a branch); under its scoped rehearsal both executables run with the same non-root service UID and absolute SQLite path. Readiness includes a real opposite-binary refusal test before each transition. Do not substitute the earlier Go-only stable sibling lock: old Python does not honor it.

One Nginx master is gracefully reconfigured, not restarted. During each phase, retain one in-flight SSE request, close new admissions and observe 503 without a second model POST, allow the existing request to finish and check the exact persisted balance. For Go, signal SIGTERM while the stream is held, and assert it retains the shared writer lock until the durable transition is complete. In the Python-return phase, start the unmodified old executable on the same inode and verify its prior rows unchanged before a third settled request. Assert three IDs, three provider POSTs, three 394-Credit charges. Go's /usage calls and their exclusive synthetic bucket delta are checked separately. This is an HTTP/gateway-process/two-way-lock exercise, not a complete site replacement. It does not exercise crashed ambiguous rows, an enabled old disposition timer, all WebSocket drain paths, or production Nginx.

The old scheduler is never enabled in this ephemeral runner. That is **not** proof that rollback is safe with real pre-existing scheduled jobs or ambiguous dispatch rows. No service from the production environment is reached. Independent target acceptance, real scheduler guard and full route coverage remain required before deployment.

## Run on an explicitly confirmed isolated VM (not a production host)

A fresh Ubuntu 24.04 host with PID 1 systemd, an ordinary fixture account with passwordless sudo for transient units, a local Nginx binary (no running host Nginx), and Python cryptography is required. Do not set GitHub runner variables. The guard checks installed/running gateway/disposer units and rejects conventional ingress ports and known production paths. It retains PrivateNetwork, PrivateTmp (Chat/WS stage), no-new-privileges and the pinned Python/Go fixtures. This is an independent synthetic exercise, not target production acceptance.

Prepare checkouts without credentials or production data: this rehearsal commit at the workspace root, `pinned-legacy` at `085e09a14892805db2cdd11abee9fe71d68c1d9a`, and `pinned-go` at `a94ea4683ebdb7542c175c2ee52bf3fff7af1de0`. Use the existing verified Go 1.26.10 and warmed module cache; build with `GOPROXY=off GOTOOLCHAIN=local GOWORK=off`. From the rehearsal checkout, as the non-root account:

```sh
umask 077
export GITHUB_WORKSPACE="$(pwd -P)"
export GO_FIXTURE_SHA=a94ea4683ebdb7542c175c2ee52bf3fff7af1de0
export RUNNER_TEMP="$(mktemp -d "$HOME/kivastep-rehearsal-XXXXXXXX")"
mkdir -m 700 "$RUNNER_TEMP/roundtrip-artifacts"
(cd pinned-go/go-gateway/experiments/stateproof &&
  GOPROXY=off GOTOOLCHAIN=local GOWORK=off go build -trimpath \
    -o "$RUNNER_TEMP/roundtrip-artifacts/kivastep-go-fixture" ./cmd/kivastep-go-fixture)
```

Check the actual hostname belongs to the approved disposable VM before opting in. Change `kivastep-rehearsal` below only to the approved VM's actual hostname (confirm it explicitly, do not set it programmatically from an unknown machine). The root-owned marker is deliberately inside `/run` and disappears on reboot. It must not be created on either production machine.

```sh
export KIVASTEP_DISPOSABLE_HOST=1
export KIVASTEP_CONFIRM_HOSTNAME=kivastep-rehearsal
test "$(cat /proc/sys/kernel/hostname)" = "$KIVASTEP_CONFIRM_HOSTNAME" || exit 1
printf '%s\n' "$KIVASTEP_CONFIRM_HOSTNAME" > "$RUNNER_TEMP/disposable-marker"
sudo -n install -o root -g root -m 0444 "$RUNNER_TEMP/disposable-marker" /run/kivastep-disposable-rehearsal
(
  trap 'sudo -n rm -f /run/kivastep-disposable-rehearsal' EXIT
  bash go-gateway/deploy/roundtrip-handoff.sh &&
    bash go-gateway/deploy/guarded-job-rehearsal.sh
)
```

Use private working directories outside `/tmp` and `/var/tmp`; systemd hides those during the main round trip. Both commands must succeed without replacing the SQLite inode: three one-time Chat settlements, one 1,507-Credit WS settlement, 503 on new upgrade during drain, and no legacy task mutation on ambiguous rollback. If either refuses, keep its diagnostic and do not bypass the guard. Remove the marker even on failure (only from this approved temporary VM).
