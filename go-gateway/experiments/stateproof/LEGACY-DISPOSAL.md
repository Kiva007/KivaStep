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
