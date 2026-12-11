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
		{"positive", disposalSettled},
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
			} else if tc.want == disposalSettled {
				if got.credits != 127 || got.reason != "no_usage_probe" {
					t.Fatalf("unexpected probe settlement: %+v", got)
				}
				assertDisposalDB(t, l, "settled", 127, "auto_settle", 1)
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

func TestSyntheticDisposalNoUsageAttribution(t *testing.T) {
	for _, tc := range []struct {
		name, state, reason string
	}{
		{"other_credits_context_only", disposalSettled, "no_usage_probe"},
		{"shared_pair_written_after_preview", disposalReview, "shared_probe_snapshots"},
		{"missing_pair_cannot_dedupe", disposalReview, "no_usage_window_incomplete"},
		{"typed_unmeasurable_is_not_zero", disposalReview, "no_usage_attribution_unknown"},
		{"failed_post_is_not_absent", disposalReview, "no_usage_attribution_unknown"},
		{"recovered_crash_is_not_proven_unspent", disposalReview, "no_usage_attribution_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, _ := fixture(t)
			ctx := context.Background()
			probe := validDisposalProbe()
			switch tc.name {
			case "other_credits_context_only":
				other := float64(909)
				probe.otherCredits = &other
			case "missing_pair_cannot_dedupe":
				probe.postRemaining = nil
			case "typed_unmeasurable_is_not_zero", "failed_post_is_not_absent":
				status := "unmeasurable"
				if tc.name == "failed_post_is_not_absent" {
					status = "usage_error"
				}
				probe.status, probe.delta, probe.postRemaining = &status, nil, nil
			}
			if tc.name == "recovered_crash_is_not_proven_unspent" {
				l.now = func() time.Time { return instant(disposalFixtureStart) }
				l.newID = func() (string, error) { return timeoutFixtureID, nil }
				if _, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 20)); err != nil {
					t.Fatal(err)
				}
				// The startup status rewrite alone cannot tell whether the
				// process died before sending or after an unobserved POST.
				if err := l.recoverSynthetic(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				seedDisposalTimeout(t, l, false, nil, nil, probe)
			}
			if tc.name == "shared_pair_written_after_preview" {
				seedDisposalTarget(t, l, competingFixtureID, disposalFixturePrior, final{status: "unknown"})
				before, err := l.previewDisposal(ctx, timeoutFixtureID)
				if err != nil || before.state != disposalSettled {
					t.Fatalf("preview=%+v err=%v", before, err)
				}
				if err := l.replaceProbe(ctx, competingFixtureID, probe); err != nil {
					t.Fatal(err)
				}
			}
			got, err := l.applyDisposal(ctx, timeoutFixtureID)
			if err != nil || got.state != tc.state || got.reason != tc.reason {
				t.Fatalf("disposition=%+v err=%v; want %s %s", got, err, tc.state, tc.reason)
			}
			if tc.state == disposalSettled {
				if again, err := l.applyDisposal(ctx, timeoutFixtureID); err != nil || again.state != disposalUnchanged {
					t.Fatalf("repeat=%+v err=%v", again, err)
				}
				assertDisposalDB(t, l, "settled", 127, "auto_settle", 1)
			} else {
				assertDisposalDB(t, l, "unknown", 0, "auto_settle", 0)
				assertDisposalDB(t, l, "unknown", 0, "release", 0)
			}
		})
	}
}

func seedDisposalDisconnect(t *testing.T, l *ledger, input, output, cache, delta int64, conflict *string, complete bool) {
	t.Helper()
	ctx := context.Background()
	reason, ok := "client_disconnect", "ok"
	seedDisposalTarget(t, l, timeoutFixtureID, disposalFixtureStart, final{status: "unknown", reason: &reason})
	at := instant(disposalFixtureStart).UnixMilli()
	earlier, noCache := int64(1), int64(0)
	frames := []frameEvidence{
		{frameNo: 1, kind: "usage", input: &earlier, output: &earlier, cached: &noCache, observedAtMS: &at},
		{frameNo: 2, kind: "usage", input: &input, output: &output, cached: &cache, conflict: conflict, observedAtMS: &at},
	}
	if !complete {
		frames[1].cached = nil
	}
	if err := l.appendObservedFrames(ctx, timeoutFixtureID, frames, evidenceSummary{}); err != nil {
		t.Fatal(err)
	}
	if err := l.replaceProbe(ctx, timeoutFixtureID, probeSnapshot{delta: &delta, status: &ok}); err != nil {
		t.Fatal(err)
	}
}

func TestSyntheticDisposalDisconnectFlatPriceAndTolerance(t *testing.T) {
	for _, tc := range []struct {
		name string
		input, output, cache, delta, wantCredits int64
		conflict, incomplete bool
	}{
		{"floor_tolerance_inclusive_and_ceiling", 10, 4, 3, 1132, 132, false, false},
		{"floor_tolerance_one_past", 10, 4, 3, 1133, 0, false, false},
		{"fraction_tolerance_lower_inclusive", 1000000, 0, 0, 6986000, 7000000, false, false},
		{"fraction_tolerance_one_past", 1000000, 0, 0, 6985999, 0, false, false},
		{"missing_last_cache_not_fallback_to_old_frame", 10, 4, 3, 132, 0, false, true},
		{"conflicting_frame", 10, 4, 3, 132, 0, true, false},
		{"cache_over_input", 10, 4, 11, 132, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, _ := fixture(t)
			ctx := context.Background()
			var conflict *string
			if tc.conflict {
				code := "usage_rollback"
				conflict = &code
			}
			seedDisposalDisconnect(t, l, tc.input, tc.output, tc.cache, tc.delta, conflict, !tc.incomplete)
			got, err := l.applyDisposal(ctx, timeoutFixtureID)
			if tc.wantCredits == 0 {
				if err != nil || got.state != disposalReview {
					t.Fatalf("disposition=%+v err=%v; want review", got, err)
				}
				assertDisposalDB(t, l, "unknown", 0, "auto_settle", 0)
				return
			}
			if err != nil || got.state != disposalSettled || got.credits != tc.wantCredits {
				t.Fatalf("disposition=%+v err=%v; want %d", got, err, tc.wantCredits)
			}
			if again, err := l.applyDisposal(ctx, timeoutFixtureID); err != nil || again.state != disposalUnchanged {
				t.Fatalf("repeat=%+v err=%v", again, err)
			}
			var consumed, in, out, cache int64
			var credits float64
			var audits int
			err = l.db.QueryRowContext(ctx, `SELECT r.consumed,r.credits,r.prompt_tokens,r.completion_tokens,c.cached_input_tokens,
(SELECT count(*) FROM audit WHERE action='auto_settle') FROM requests r
JOIN request_cache c ON c.request_id=r.id WHERE r.id=?`, timeoutFixtureID).Scan(&consumed, &credits, &in, &out, &cache, &audits)
			if err != nil || consumed != tc.wantCredits || credits != float64(tc.wantCredits) ||
				in != tc.input || out != tc.output || cache != tc.cache || audits != 1 {
				t.Fatalf("disconnect DB: consumed=%d credits=%v in=%d out=%d cache=%d audit=%d err=%v", consumed, credits, in, out, cache, audits, err)
			}
		})
	}
}

func TestSyntheticDisposalRunOnceBoundedAndResume(t *testing.T) {
	l, _ := fixture(t)
	ctx := context.Background()
	unknownID := "go-disposal-reviewed-first"
	reason, provider := "upstream_timeout", "fixture-request"
	seedDisposalTarget(t, l, unknownID, disposalFixturePrior, final{status: "unknown", reason: &reason, upstreamID: &provider})
	seedDisposalTimeout(t, l, false, nil, nil, validDisposalProbe())
	seedDisposalTarget(t, l, competingFixtureID, disposalFixtureEnd, final{status: "unknown", reason: &reason})
	if _, err := l.runDisposalBatch(ctx, 0, maxDisposalBatch+1); err == nil {
		t.Fatal("oversized batch accepted")
	}
	page, err := l.runDisposalBatch(ctx, 0, 1)
	if err != nil || page.lastRowID <= 0 || page.scanned != 1 || page.review != 1 {
		t.Fatalf("first page=%+v err=%v", page, err)
	}
	first := page.lastRowID
	conn, err := l.db.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.exec(ctx, `CREATE TRIGGER fixture_denies_release BEFORE INSERT ON audit
WHEN NEW.action='release' BEGIN SELECT RAISE(ABORT, 'fixture'); END`)
	conn.close()
	if err != nil {
		t.Fatal(err)
	}
	page, err = l.runDisposalBatch(ctx, first, 2)
	if err == nil || page.lastRowID <= first || page.scanned != 1 || page.settled != 1 || page.released != 0 {
		t.Fatalf("partial page=%+v err=%v", page, err)
	}
	assertDisposalDB(t, l, "settled", 127, "auto_settle", 1)
	conn, err = l.db.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.exec(ctx, `DROP TRIGGER fixture_denies_release`)
	conn.close()
	if err != nil {
		t.Fatal(err)
	}
	page, err = l.runDisposalBatch(ctx, page.lastRowID, 2)
	if err != nil || page.scanned != 1 || page.released != 1 || page.settled != 0 {
		t.Fatalf("resumed page=%+v err=%v", page, err)
	}
	page, err = l.runDisposalBatch(ctx, 0, 3)
	if err != nil || page.scanned != 1 || page.review != 1 || page.settled != 0 || page.released != 0 {
		t.Fatalf("next run=%+v err=%v", page, err)
	}
	var releases int
	err = l.db.QueryRowContext(ctx, "SELECT count(*) FROM audit WHERE action='release'").Scan(&releases)
	if err != nil || releases != 1 {
		t.Fatalf("release count=%d err=%v", releases, err)
	}
}
