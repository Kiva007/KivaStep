package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"
)

const (
	dispatchProofReserved = "go-dispatch-reserved"
	dispatchProofArmed    = "go-dispatch-armed"
	dispatchProofDone     = "go-dispatch-done"
	dispatchProofLegacy   = "go-dispatch-legacy"
)

func seedTrackedDispatch(t *testing.T, l *ledger, id string) {
	t.Helper()
	l.newID = func() (string, error) { return id, nil }
	got, err := l.reserveMode(context.Background(), rsv("member-a", "ksm_fixture_b", 19), true)
	if got != id || err != nil {
		t.Fatalf("tracked reserve %q: got %q / %v", id, got, err)
	}
}

func requireDispatchState(t *testing.T, l *ledger, id, state, phase string, debit *int64) {
	t.Helper()
	ctx := context.Background()
	var s string
	var value sql.NullInt64
	var provider sql.NullString
	err := l.db.QueryRowContext(ctx, "SELECT status,consumed,upstream_request_id FROM requests WHERE id=?", id).
		Scan(&s, &value, &provider)
	if err != nil || s != state || provider.Valid || (debit == nil && value.Valid) ||
		(debit != nil && (!value.Valid || value.Int64 != *debit)) {
		t.Fatalf("%s: got %s / %v / %v / %v", id, s, value, provider, err)
	}
	p, err := readDispatchPhase(ctx, l.db, id)
	if err != nil || p != phase {
		t.Fatalf("%s: phase %q want %q / %v", id, p, phase, err)
	}
}

func TestSyntheticDispatchRecoveryAcrossCrash(t *testing.T) {
	ctx := context.Background()
	l, dir := fixture(t)
	l.newID = func() (string, error) { return dispatchProofLegacy, nil }
	if _, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 19)); err != nil {
		t.Fatal(err)
	}
	requireDispatchState(t, l, dispatchProofLegacy, "inflight", "", nil)
	cmd := exec.Command(os.Args[0], "-test.run=^TestSyntheticDispatchCrashChild$")
	cmd.Env = append(os.Environ(), "KIVASTEP_DISPATCH_CRASH_FIXTURE="+dir)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 79 {
		t.Fatalf("crash fixture did not exit at breakpoint: %v / %s", err, out)
	}
	reopened, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil { t.Fatal(err) }
	debit := int64(13)
	requireDispatchState(t, reopened, dispatchProofReserved, "inflight", dispatchReserved, nil)
	requireDispatchState(t, reopened, dispatchProofArmed, "inflight", dispatchSendIntent, nil)
	requireDispatchState(t, reopened, dispatchProofDone, "settled", dispatchFinalized, &debit)
	if permit, err := reopened.armDispatch(ctx, dispatchProofArmed); permit != nil || !errors.Is(err, errDispatchPhase) {
		t.Fatalf("lost arm receipt re-issued permit: %v / %v", permit, err)
	}
	if changed, err := reopened.finish(ctx, dispatchProofDone, final{status:"settled",consumed:&debit}); changed || err != nil {
		t.Fatalf("lost finish receipt rewrote accounting: %t / %v", changed, err)
	}
	for range 2 {
		if err := reopened.recoverSynthetic(ctx); err != nil { t.Fatal(err) }
		// Recovery is not a billing rewrite; the subsequent synthetic
		// writer verifies the phase while taking the disposition lock.
		for _, c := range []struct { id, reason string }{
			{dispatchProofArmed, "dispatch_outcome_unknown"},
			{dispatchProofLegacy, "no_usage_attribution_unknown"},
		} {
			got, err := reopened.applyDisposal(ctx,c.id)
			if err != nil || got.state != disposalReview || got.reason != c.reason {
				t.Fatalf("%s recovery outcome %+v / %v", c.id, got, err)
			}
		}
	}
	if permit, err := reopened.armDispatch(ctx, dispatchProofReserved); permit != nil || !errors.Is(err, errDispatchPhase) {
		t.Fatalf("recovered unknown row was re-armed: %v / %v", permit, err)
	}
	if got, err := reopened.applyDisposal(ctx, dispatchProofReserved); err != nil || got.state != disposalReleased || got.reason != "dispatch_not_started" {
		t.Fatalf("proven undispatched row wasn't safely released: %+v / %v", got, err)
	}
	if got, err := reopened.applyDisposal(ctx, dispatchProofReserved); err != nil || got.state != disposalUnchanged {
		t.Fatalf("disposition not idempotent: %+v / %v", got, err)
	}
	requireDispatchState(t, reopened, dispatchProofReserved, "released", dispatchFinalized, nil)
	requireDispatchState(t, reopened, dispatchProofArmed, "unknown", dispatchSendIntent, nil)
	requireDispatchState(t, reopened, dispatchProofDone, "settled", dispatchFinalized, &debit)
	var n int
	if err := reopened.db.QueryRowContext(ctx, "SELECT count(*) FROM audit WHERE action='release' AND member_id='member-a'").Scan(&n); err != nil || n != 1 {
		t.Fatalf("release audits %d / %v", n, err)
	}
}

func TestSyntheticDispatchCrashChild(t *testing.T) {
	dir := os.Getenv("KIVASTEP_DISPATCH_CRASH_FIXTURE")
	if dir == "" { t.Skip("subprocess crash harness only") }
	ctx := context.Background()
	l, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil { t.Fatal(err) }
	for _, id := range []string{dispatchProofReserved, dispatchProofArmed, dispatchProofDone} {
		seedTrackedDispatch(t,l,id)
		if id == dispatchProofReserved { continue }
		permit, err := l.armDispatch(ctx,id)
		if err != nil || permit.take("other") || !permit.take(id) || permit.take(id) {
			t.Fatalf("single-use dispatch permit failed: %v",err)
		}
	}
	debit := int64(13)
	if changed, err := l.finish(ctx,dispatchProofDone,final{status:"settled",consumed:&debit}); err != nil || !changed {
		t.Fatalf("finish before lost receipt: %t / %v", changed, err)
	}
	// Die with the other row's finish in-progress: neither its debit nor
	// the phase advanced in this transaction can survive the lost process.
	tx, err := l.db.BeginTx(ctx,nil)
	if err != nil { t.Fatal(err) }
	if _, err := tx.ExecContext(ctx,"UPDATE requests SET status='settled',consumed=99 WHERE id=?",dispatchProofArmed); err != nil {
		t.Fatal(err)
	}
	if err := finalizeDispatch(ctx,tx,dispatchProofArmed,dispatchSendIntent); err != nil {
		t.Fatal(err)
	}
	os.Exit(79)
}

func TestSyntheticDispatchReserveAndArmRollback(t *testing.T) {
	l, _ := fixture(t)
	ctx := context.Background()
	const id = "go-dispatch-injected"
	tx, err := l.db.BeginTx(ctx,nil)
	if err != nil { t.Fatal(err) }
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, createDispatchTable); err != nil { t.Fatal(err) }
	if _, err := tx.ExecContext(ctx, "CREATE TRIGGER deny_dispatch_insert BEFORE INSERT ON go_dispatch "+
		"BEGIN SELECT RAISE(ABORT,'fixture phase fault'); END"); err != nil { t.Fatal(err) }
	if err := tx.Commit(); err != nil { t.Fatal(err) }
	l.newID = func() (string,error) { return id,nil }
	if got, err := l.reserveMode(ctx,rsv("member-a","ksm_fixture_b",19),true); got != "" || err == nil {
		t.Fatalf("reserve ignored phase fault: %q / %v",got,err)
	}
	var n int
	if err := l.db.QueryRowContext(ctx,"SELECT count(*) FROM requests WHERE id=?",id).Scan(&n); err != nil || n != 0 {
		t.Fatalf("phase failure left request: %d / %v",n,err)
	}
	tx2, err := l.db.BeginTx(ctx,nil)
	if err != nil { t.Fatal(err) }
	defer tx2.Rollback()
	if _, err := tx2.ExecContext(ctx,"DROP TRIGGER deny_dispatch_insert"); err != nil { t.Fatal(err) }
	if _, err := tx2.ExecContext(ctx, "CREATE TRIGGER deny_dispatch_arm BEFORE UPDATE ON go_dispatch "+
		"WHEN NEW.phase='send_intent' BEGIN SELECT RAISE(ABORT,'fixture arm fault'); END"); err != nil { t.Fatal(err) }
	if err := tx2.Commit(); err != nil { t.Fatal(err) }
	seedTrackedDispatch(t,l,id)
	if permit, err := l.armDispatch(ctx,id); permit != nil || err == nil {
		t.Fatalf("failed arm issued a permit: %v / %v",permit,err)
	}
	if changed, err := l.finish(ctx,id,final{status:"unknown"}); changed || !errors.Is(err,errDispatchPhase) {
		t.Fatalf("unarmed finalization was allowed: %t / %v",changed,err)
	}
	requireDispatchState(t,l,id,"inflight",dispatchReserved,nil)
}

func TestSyntheticDispatchFinalizedWithoutEvidenceStillReview(t *testing.T) {
	l,_ := fixture(t)
	ctx := context.Background()
	const id = "go-dispatch-completed-unknown"
	seedTrackedDispatch(t,l,id)
	permit, err := l.armDispatch(ctx,id)
	if err != nil || !permit.take(id) { t.Fatalf("arm: %v",err) }
	reason := "upstream_timeout"
	if ok, err := l.finish(ctx,id,final{status:"unknown",reason:&reason}); err != nil || !ok {
		t.Fatalf("finish unknown: %t / %v",ok,err)
	}
	requireDispatchState(t,l,id,"unknown",dispatchFinalized,nil)
	if out, err := l.applyDisposal(ctx,id); err != nil || out.state != disposalReview || out.reason != "dispatched_without_charge_evidence" {
		t.Fatalf("acknowledged uncertain dispatch not retained: %+v / %v",out,err)
	}
}
