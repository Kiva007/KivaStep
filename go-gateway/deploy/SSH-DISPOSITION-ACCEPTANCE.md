# Disposition handoff acceptance: external scheduler and SSH

This checklist is for an isolated, disposable guest and a synthetic ledger only. It is not a deployment runbook or an authorization to change the live host. The production scheduler is external and currently invokes a privileged Python script over SSH; it is not a host timer. Manual residual/gap scripts also use SSH, but the inventory does not establish that they execute the same command or have the same effective permissions. Round 10 (rehearsal 26a2ba9, Go fixture a94ea46, Python 085e09a) proved same-inode roundtrip and synthetic timer fencing; it did not validate this SSH entry or the actual legacy job.

## Before starting

- Inventory scheduled, delayed/retried, and manual invocations separately. Record executable/launcher identity, effective UID and privilege class, whether an alternate writer remains callable, and whether the remote process has a stable execution ID and authoritative terminal result. Keep identities, keys and ledger contents out of output. A missing or ambiguous capability/exit result means unverified, not denied or drained.
- Pin clean checkouts for the launcher/permission fixture, the gateway, and the legacy callback. Declare the verified Go toolchain, exact build target and vetted module cache (or verified binary digest). Run the exact build offline as the non-root fixture UID before starting services. Record SHA-256. Keep the disposable VM guard and local-only synthetic services.
- The trigger account must not itself be able to modify the ledger or edit the controlled launcher/configuration. Inventory inherited grants and any separately privileged manual automation. One guarded path is not sufficient if the same identities can bypass it. Preserve privileged emergency recovery as a distinct, authorized and auditable operation; never count it as ordinary routine access.

## Evidence matrix

| Case | Required independent result |
| --- | --- |
| Scheduled SSH invocation, legacy owns ledger | Guarded legacy callback runs against the synthetic database; inclusive control case settles 127 once. Report remote exit status, unique job identity and before/after counters. |
| Existing legacy job remains alive | Even with external scheduling paused, Go acquisition is refused while the remote job owns the lease. Authority, ledger and audit remain unchanged. |
| SSH session drops after dispatch | Loss of SSH is not proof of completion. Join the remote execution by its identity; reject handoff until the process tree is terminal and the lease is free. Detached, missing or conflicting evidence blocks handoff. |
| Delayed or replayed legacy invocation after Go acquires | Refused before the old callback opens the ledger for writes. Do not infer this from a disabled scheduler. |
| Deprecated direct command and separate manual writer after Go acquires | Using the equivalent restricted identities, both legacy direct entries are denied by the effective permission surface. Check no ledger/audit writes and no backup side effects. The exact live grants are a subsequent read-only verification, not inferred from fixture sudo rules. |
| Authorized manual review under Go | A synthetic review case can be resolved through the intended controlled operator workflow once, with one attributable audit event. Repeating the same resolution must not change the ledger. |
| Backup verification collision | Fail closed without changing held amounts, consumed credits or audit; after the collision clears, a clean retry changes them exactly once. Keep the legacy backup method for this parity case. |
| Python rollback with ambiguous durable dispatch | First deny new admissions and join Go; on the original SQLite inode, refuse legacy activation before mutation when unresolved send intent remains. Preserve unknown status, held amount, consumed credits and audit byte-for-byte at the logical row level. |
| Clean return to Python | Once the write owner is released and the guard permits return, the pinned Python service and controlled job can run on the same inode without restoring an older database. |

For each row report exact source and artifact pins, observed exit results, whether the callback executed, the writer owner before/after, and synthetic ledger/audit deltas. A skipped case is not a pass. The complete-gateway acceptance remains separate: include member isolation, no static member connectivity card, and separate admin pending-review/in-flight Credits lines. No real requests, production credentials, live SQLite or production permission mutations in this rehearsal.

## Runnable first slice

Run `bash go-gateway/deploy/ssh-disposition-rehearsal.sh` from a clean checked-out candidate on an already approved disposable host. Use the hostname/marker and canonical `GITHUB_WORKSPACE`/`RUNNER_TEMP` directions in FULL-GATEWAY-REHEARSAL.md, with Go 1.26.10, OpenSSH server installed and `/run/sshd` present. This script uses local fixture keys, a temporary system account and a loopback-only OpenSSH daemon; it refuses production paths. It compiles a standalone standard-library Go lease contender with the network off (GOPROXY=off). Clean up the existing disposable marker as documented after the run.

This first slice proves SSH disconnect/remote job tracking, the real kernel lock with a Go contender, permission refusal for the temporary identity, delayed legacy refusal, and once-only crediting through a synthetic operator RPC. It does not wire the full Go gateway or production permissions, run the real disposer, verify the live backup race, or add an actual scheduler. Those matrix rows remain open.
