# Synthetic scheduler handoff rehearsal

This is a disposable SQLite proof, not a scheduler or service installation. It
does not touch production, call any upstream, or acquire the gateway's OS
writer lock. The fixture admission gate is process-local and coordinates only
the child started by the test.

From this exact reviewed checkout, with Go 1.26.10, Python 3 and the existing
stateproof oracle dependencies, run in the isolated acceptance environment:

```sh
cd go-gateway/experiments/stateproof
go test -race -count=1 -run '^TestSyntheticTimer(Handoff|RollbackGuard)' -v
```

## Required observations

1. The test starts one pinned legacy Python child in a marked temporary
   database, waits until the child signals active, closes legacy scheduling, and
   verifies that another tick is rejected and Go has not acquired the handoff.
   After the legacy process exits, its one release is visible in the same
   SQLite database. No production condition is implied by this mock barrier.
2. Go reopens that same database, recovers the fixture, pages the new disposer
   one row at a time, settles a timeout at 127 Credits, releases one proven
   unattempted hold, and retains one uncertain dispatch. A new Go run from cursor
   zero after reopen must not duplicate any release, audit, or charge.
3. A separate rollback fixture checks the exact common no-probe/no-usage/no-ID
   selection predicate that would allow the stock Python path to release an
   ambiguous Go row. The test-only launcher refuses the entire legacy tick
   before backup or mutation while any tracked row is unresolved (or any row is
   inflight). A fixture with only terminal tracked rows lets the pinned Python
   code process old rows normally, on the same SQLite database.

The Python fixture checks the Git blob of the repository's legacy script.
It observes the no-evidence branch also present in the deployed script; it does
not claim equivalence with the deployed script's extra timeout branch. It
redirects both database and backup paths into the temporary fixture. Do not
install this launcher or change a production timer based on this test. The
read-only rollback check is not a lock and relies on admission remaining
closed and all other writers being stopped or fenced.

## Still needs a real isolation-host rehearsal

- Name and inspect the actual scheduler and worker invocations, disable future
  old ticks, and wait for any active worker to exit before admitting a new
  writer. Verify no legacy retry can start during the handoff.
- Drain pending HTTP/SSE/WS and enforce the process-level writer lease. Use one
  current SQLite database and a validated backup; do not restore a stale copy.
- Under the new owner, exercise duplicate triggers and an interrupted bounded
  sweep; capture counts and audit deltas. Until tested with the exact deployed
  legacy version and fenced entrypoint, leave its automatic disposer stopped
  on rollback rather than letting it release ambiguous Go-origin rows.
