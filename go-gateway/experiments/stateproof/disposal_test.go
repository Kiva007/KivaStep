package stateproof

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

const (
	disposalFixtureStart = "2027-02-01T01:00:00+00:00"
	disposalFixtureEnd   = "2027-02-01T01:00:01+00:00"
	disposalFixturePrior = "2027-02-01T00:59:59+00:00"
	timeoutFixtureID     = "go-timeout-disposal-fixture"
	competingFixtureID   = "go-competing-disposal-fixture"
)

func seedDisposalTarget(t *testing.T, l *ledger, id, at string, f final) {
	t.Helper()
	ctx := context.Background()
	l.now = func() time.Time { return instant(at) }
	l.newID = func() (string, error) { return id, nil }
	got, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 20))
	if err != nil || got != id {
		t.Fatalf("disposal reservation: id=%q err=%v", got, err)
	}
	updated, err := l.finish(ctx, id, f)
	if err != nil || !updated {
		t.Fatalf("disposal finish: updated=%t err=%v", updated, err)
	}
}

func validDisposalProbe() probeSnapshot {
	pre, post, delta, other, status := int64(9000), int64(8873), int64(127), float64(0), "ok"
	return probeSnapshot{
		preRemaining: &pre, postRemaining: &post, delta: &delta, otherCredits: &other, status: &status,
	}
}

func seedDisposalTimeout(t *testing.T, l *ledger, frames bool, latency *int64, conflict *string, probe probeSnapshot) {
	t.Helper()
	ctx := context.Background()
	reason := "upstream_timeout"
	seedDisposalTarget(t, l, timeoutFixtureID, disposalFixtureStart, final{
		status: "unknown", reason: &reason, latencyMS: latency,
	})
	var rows []frameEvidence
	if frames {
		in, out, cache := int64(90), int64(1), int64(0)
		atMS := instant(disposalFixtureStart).UnixMilli()
		rows = []frameEvidence{{
			frameNo: 1, kind: "usage", input: &in, output: &out, cached: &cache, conflict: conflict, observedAtMS: &atMS,
		}}
	}
	// Even zero usage rows may have a separately recorded summary.
	if err := l.appendObservedFrames(ctx, timeoutFixtureID, rows, evidenceSummary{}); err != nil {
		t.Fatal(err)
	}
	if err := l.replaceProbe(ctx, timeoutFixtureID, probe); err != nil {
		t.Fatal(err)
	}
}

func assertDisposalDB(t *testing.T, l *ledger, state string, charge int64, action string, audits int) {
	t.Helper()
	var got string
	var consumed, in, out sql.NullInt64
	var credits sql.NullFloat64
	var cache, n int
	ctx := context.Background()
	err := l.db.QueryRowContext(ctx, `SELECT status,consumed,credits,prompt_tokens,completion_tokens,
(SELECT count(*) FROM request_cache WHERE request_id=r.id)
FROM requests r WHERE r.id=?`, timeoutFixtureID).Scan(&got, &consumed, &credits, &in, &out, &cache)
	if err != nil || got != state || in.Valid || out.Valid || cache != 0 {
		t.Fatalf("disposal row: state=%q in=%v out=%v cache=%d err=%v", got, in, out, cache, err)
	}
	if charge == 0 {
		if consumed.Valid || credits.Valid {
			t.Fatalf("uncharged row: consumed=%v credits=%v", consumed, credits)
		}
	} else if !consumed.Valid || consumed.Int64 != charge || !credits.Valid || credits.Float64 != float64(charge) {
		t.Fatalf("unexpected charge: %v %v", consumed, credits)
	}
	err = l.db.QueryRowContext(ctx, `SELECT count(*) FROM audit WHERE action=? AND member_id='member-a'`, action).Scan(&n)
	if err != nil || n != audits {
		t.Fatalf("disposal audit count=%d want=%d err=%v", n, audits, err)
	}
}

func TestSyntheticDisposalTimeoutExclusiveAndBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, competitorAt, rewrite, want string
	}{
		{"exclusive", "", "", disposalSettled},
		{"inclusive_start", disposalFixtureStart, "", disposalReview},
		{"inclusive_end", disposalFixtureEnd, "", disposalReview},
		{"equivalent_z_end", disposalFixtureEnd, "2027-02-01T01:00:01Z", disposalReview},
		{"equivalent_fraction_end", disposalFixtureEnd, "2027-02-01T01:00:01.000000+00:00", disposalReview},
		{"earlier_start_alone_not_a_match", disposalFixturePrior, "", disposalSettled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, _ := fixture(t)
			ctx := context.Background()
			latency := int64(1000)
			seedDisposalTimeout(t, l, true, &latency, nil, validDisposalProbe())
			if tc.competitorAt != "" {
				seedDisposalTarget(t, l, competingFixtureID, tc.competitorAt, final{status: "unknown"})
				if tc.rewrite != "" {
					tx, err := l.db.BeginTx(ctx, nil)
					if err != nil {
						t.Fatal(err)
					}
					defer tx.Rollback()
					if _, err := tx.ExecContext(ctx, "UPDATE requests SET at=? WHERE id=?", tc.rewrite, competingFixtureID); err != nil {
						t.Fatal(err)
					}
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
				}
			}
			got, err := l.applyDisposal(ctx, timeoutFixtureID)
			if err != nil || got.state != tc.want {
				t.Fatalf("disposition=%+v err=%v want=%s", got, err, tc.want)
			}
			if tc.want == disposalSettled {
				if got.reason != "exclusive_timeout_probe" || got.credits != 127 {
					t.Fatalf("unexpected settlement detail %+v", got)
				}
				again, err := l.applyDisposal(ctx, timeoutFixtureID)
				if err != nil || again.state != disposalUnchanged {
					t.Fatalf("repeat disposal=%+v err=%v", again, err)
				}
				assertDisposalDB(t, l, "settled", 127, "auto_settle", 1)
			} else {
				assertDisposalDB(t, l, "unknown", 0, "auto_settle", 0)
			}
		})
	}
}

func TestSyntheticDisposalRechecksAfterLateEvidence(t *testing.T) {
	l, _ := fixture(t)
	ctx := context.Background()
	latency := int64(1000)
	probe := validDisposalProbe()
	seedDisposalTimeout(t, l, true, &latency, nil, probe)
	seedDisposalTarget(t, l, competingFixtureID, disposalFixturePrior, final{status: "unknown"})
	preview, err := l.previewDisposal(ctx, timeoutFixtureID)
	if err != nil || preview.state != disposalSettled || preview.credits != 127 {
		t.Fatalf("initial preview=%+v err=%v", preview, err)
	}
	// Deterministic lost-exclusivity barrier: the independent writer commits
	// B after reading A but before A's apply transaction takes the lock.
	if err := l.replaceProbe(ctx, competingFixtureID, probe); err != nil {
		t.Fatal(err)
	}
	applied, err := l.applyDisposal(ctx, timeoutFixtureID)
	if err != nil || applied.state != disposalReview || applied.reason != "shared_probe_snapshots" {
		t.Fatalf("apply reused stale evidence: %+v err=%v", applied, err)
	}
	assertDisposalDB(t, l, "unknown", 0, "auto_settle", 0)
}

func TestSyntheticDisposalIncompleteEvidenceStaysForReview(t *testing.T) {
	for _, name := range []string{"latency", "pre", "post", "delta_mismatch", "unknown_other", "positive_other", "frame_conflict"} {
		t.Run(name, func(t *testing.T) {
			l, _ := fixture(t)
			ctx := context.Background()
			ms, other, mismatch, conflict := int64(1000), float64(1), int64(128), "usage_rollback"
			latency, code, p := &ms, (*string)(nil), validDisposalProbe()
			switch name {
			case "latency":
				latency = nil
			case "pre":
				p.preRemaining = nil
			case "post":
				p.postRemaining = nil
			case "delta_mismatch":
				p.delta = &mismatch
			case "unknown_other":
				p.otherCredits = nil
			case "positive_other":
				p.otherCredits = &other
			case "frame_conflict":
				code = &conflict
			}
			seedDisposalTimeout(t, l, true, latency, code, p)
			got, err := l.applyDisposal(ctx, timeoutFixtureID)
			if err != nil || got.state != disposalReview {
				t.Fatalf("disposition=%+v err=%v", got, err)
			}
			assertDisposalDB(t, l, "unknown", 0, "auto_settle", 0)
		})
	}
}

func TestSyntheticDisposalNoUsageReleaseAndAudit(t *testing.T) {
	for _, tc := range []struct {
		name, want string
	}{
		{"missing_delta", disposalReleased},
		{"ok_zero", disposalReleased},
		{"zero_untrusted", disposalReview},
		{"identified", disposalReview},
		{"positive", disposalReview},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, _ := fixture(t)
			ctx := context.Background()
			ok, zero := "ok", int64(0)
			var probe probeSnapshot
			switch tc.name {
			case "ok_zero":
				probe = probeSnapshot{delta: &zero, status: &ok}
			case "zero_untrusted":
				probe = probeSnapshot{delta: &zero}
			case "positive":
				probe = validDisposalProbe()
			}
			seedDisposalTimeout(t, l, false, nil, nil, probe)
			if tc.name == "identified" {
				tx, err := l.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err := tx.ExecContext(ctx, "UPDATE requests SET upstream_request_id='fixture-id' WHERE id=?", timeoutFixtureID); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			got, err := l.applyDisposal(ctx, timeoutFixtureID)
			if err != nil || got.state != tc.want {
				t.Fatalf("disposition=%+v err=%v want=%s", got, err, tc.want)
			}
			if tc.want == disposalReleased {
				again, err := l.applyDisposal(ctx, timeoutFixtureID)
				if err != nil || again.state != disposalUnchanged {
					t.Fatalf("repeat release=%+v err=%v", again, err)
				}
				assertDisposalDB(t, l, "released", 0, "release", 1)
			} else {
				assertDisposalDB(t, l, "unknown", 0, "release", 0)
			}
		})
	}
}

func TestSyntheticDisposalAuditFailureRollsBackDebit(t *testing.T) {
	l, _ := fixture(t)
	ctx := context.Background()
	latency := int64(1000)
	seedDisposalTimeout(t, l, true, &latency, nil, validDisposalProbe())
	conn, err := l.db.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.exec(ctx, `CREATE TRIGGER fixture_denies_auto_audit BEFORE INSERT ON audit
WHEN NEW.action='auto_settle' BEGIN SELECT RAISE(ABORT, 'fixture'); END`)
	conn.close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.applyDisposal(ctx, timeoutFixtureID); err == nil {
		t.Fatal("expected injected audit write failure")
	}
	assertDisposalDB(t, l, "unknown", 0, "auto_settle", 0)
}
