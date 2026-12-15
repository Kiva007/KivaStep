# Shared-inode disposition rehearsal

Synthetic-only slice, not a rollout authorization. This candidate keeps actual gateway binary source at df99632, pins the Python ledger to 085e09a, and runs the redacted logic-equivalent old disposer from the checked-in patch (not an unredacted production script). No provider traffic, external credentials or production paths are accepted.

On the explicitly approved disposable rehearsal VM, install Go 1.26.10, OpenSSL, Python cryptography, patch, iproute2 and util-linux. Check out this candidate and the pinned legacy revision as clean trees. Mark and confirm the disposable host with the same root-owned 0444 hostname marker used in Round 11. Set GOMODCACHE to your verified/prewarmed stateproof cache, then run:

    bash go-gateway/deploy/production-parity/disposer-actual-gateway.sh /path/to/pinned-legacy

Builds the actual staged gateway with GOPROXY=off, records Git HEAD and binary digest, and executes the test as the unprivileged invoking user in a fresh loopback-only namespace. The local callback wrapper holds both real lock inodes; the launcher exits and the child inherits them. The Go CLI must fail before readiness while the child is alive; pidfd tracks actual child termination. The callback settles 127 Credits and releases the locks. The real gateway then starts, returns healthz, and both of its open lock file descriptors must point to the recorded stable inodes. A legacy retry while Go is live cannot change the ledger. After Go shuts down, a clean retry is idempotent and a synthetic committed ambiguous dispatch rejects before any legacy write or backup. Return the commit, binary digest, exit code and trailing JSON.

This closes process-and-inode integration against a synthetic ledger. It does not run OpenSSH in that same invocation (Round 11 tested SSH separately), validate live permissions/actual scheduler, run the exact unredacted source, exercise all gateway routes, or authorize production changes.
