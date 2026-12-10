# Timeout disposal compatibility on same-database rollback

The default Linux test uses a hash-pinned fixture with comments/docstring
redacted. Its executable Python AST was checked against the exact deployed
disposer, reconstructed from the baseline and Muse’s patch and verified as
`d4e1ba16b05566586ba962112ea7b26f0104750fc3477b79718048acf8b65fb3`.
To exercise the exact artifact rather than the redacted fixture, point
`KIVASTEP_LEGACY_DISPOSER_ORACLE` at it; the test rejects a different hash.
Only path settings are redirected, and only to a marked synthetic database.

Run `go test -run TestOldDisposerOnGoWrittenTimeoutRowsAfterHandoff` from
this directory (Python 3 and GNU patch required for the default fixture).
Go writes reservation, timeout, probe and frame evidence, then the legacy
task opens the same database. A repeat pass must not change the charge.
An isolated probe-only settlement writes no token/cache evidence; an
exact inclusive-end overlap must leave the row for review. Preserve Python’s
whole UTC seconds with the numeric `+00:00` offset in `requests.at`; the
negative controls demonstrate why an equivalent instant with `Z` or a
fraction changes the legacy text comparison.

NULL latency/endpoint fields skip their corresponding checks; NULL
`probe_other_credits` is not zero. A prior-starting open request is not
counted as a competing start. These characterize the legacy implementation;
the cases do not establish that every synthetic combination is reachable
through the live gateway. This does not implement a Go disposer, exercise
the reverse direction, or approve changing the settlement policy.

## Go acceptance: recheck evidence after taking the write lock

Run `python3 -I -B testdata/legacy_disposal_snapshot_race.py` here for the
deterministic legacy characterization (isolated rollback-journal fixture).
A qualifies for probe-only timeout settlement. B already exists outside A's
start window, with no competing probe recorded. The hook commits B's identical
probe window after the snapshot's SHA check passes and before the disposer opens
its write connection. A still has status `unknown`. The pinned legacy oracle
charges 127 in both this case and the unchanged-evidence control; reruns do not
charge again. This demonstrates stale attribution in the fixture, not a
production incident, and is separate from the backup SHA mismatch/abort case.

For the Go disposer use a deterministic barrier at the same point. The
unchanged control must settle once, using the probe only (NULL tokens, no cache
row). With B's evidence committed before the lock, A must remain uncharged and
marked for review. Re-read current status, frame/probe inputs and the
exclusivity predicates in the same short owner write transaction that applies
the result; a status-only compare-and-set cannot protect against this case.
Do not keep the write lock open during snapshot creation. A timestamped backup
file may survive a failed SHA check, so verify the backup result and the
committed sentinel before treating it as usable. No Go disposer or production
policy change is included in this test.
