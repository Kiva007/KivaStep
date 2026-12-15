# Restricted SSH and staged gateway: synthetic integrated proof

On the already-approved disposable Ubuntu host, use the regular disposable
hostname marker, exact clean candidate checkout and pinned legacy checkout at
`085e09a14892805db2cdd11abee9fe71d68c1d9a`. Install OpenSSH only on the disposable
host; `/usr/sbin/sshd` and `/run/sshd` must exist. Use Go 1.26.10 and verified,
warmed module inputs (the wrapper builds the staged fixture offline).

```bash
bash go-gateway/deploy/production-parity/disposer-actual-gateway.sh --ssh /path/to/pinned-legacy
```

The wrapper prints the checkout SHA and actual staged gateway binary digest, then
creates a loopback-only network namespace. A private SSH daemon uses an ephemeral
key and account, forced allowlisted commands, no shell/forwarding/TTY, and a
peer-credential-checked local broker. Gateway and guarded disposition run as the
non-root fixture UID and contend on the actual synthetic SQLite's writer locks;
the SSH identity itself has no access to the ledger directory or direct sudo.
This run does not use the standalone Go lock contender or a synthetic insert as a
substitute for the legacy disposal algorithm.

Expected: original SSH dispatch connection is killed while the remote writer
survives; its PID descriptor records actual exit, and its inherited job fence
blocks the staged Go gateway before readiness; guarded redacted legacy
disposition settles 127 Credits once. The staged Go gateway takes both stable
locks and rejects late legacy writes; its final conflicting dispatch state
prevents retroactive legacy settlement. All checks use one synthetic database
inode; no real requests or edits of live permissions/schedulers.

No production credentials, production writes, actual Go manual-review workflow,
real automatic scheduler, or whole-site acceptance is established by this test.
