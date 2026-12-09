package stateproof

import (
	"context"
	"database/sql"
	"os/exec"
	"testing"
	"time"
)

func TestOldDisposerOnGoWrittenTimeoutRowsAfterHandoff(t *testing.T) {
	const (
		start = "2027-02-01T01:00:00+00:00"
		end   = "2027-02-01T01:00:01+00:00"
	)
	ms, zero, input, output, total, pre, post, delta := int64(1000), int64(0), int64(90), int64(1), int64(91), int64(9000), int64(8873), int64(127)
	ok, reason, conflict := "ok", "upstream_timeout", "usage_rollback"
	otherZero := float64(0)
	for _, tc := range []struct {
		name, competingAt, rewrite string
		latency, pre, post         *int64
		other                      *float64
		shared, conflict, settles  bool
	}{
		{"isolated", "", "", &ms, &pre, &post, &otherZero, false, false, true},
		{"inclusive_go_boundary", end, "", &ms, &pre, &post, &otherZero, false, false, false},
		{"noncanonical_z_negative_control", end, "2027-02-01T01:00:01Z", &ms, &pre, &post, &otherZero, false, false, true},
		{"noncanonical_fraction_negative_control", end, "2027-02-01T01:00:01.000000+00:00", &ms, &pre, &post, &otherZero, false, false, true},
		{"shared_window", "2027-02-01T00:59:59+00:00", "", &ms, &pre, &post, &otherZero, true, false, false},
		{"missing_latency_skips_overlap", end, "", nil, &pre, &post, &otherZero, false, false, true},
		{"missing_pre_skips_shared", "2027-02-01T00:59:59+00:00", "", &ms, nil, &post, &otherZero, true, false, true},
		{"missing_post_skips_shared", "2027-02-01T00:59:59+00:00", "", &ms, &pre, nil, &otherZero, true, false, true},
		{"missing_other_is_not_zero", "", "", &ms, &pre, &post, nil, false, false, false},
		{"conflicting_usage_frame", "", "", &ms, &pre, &post, &otherZero, false, true, false},
		{"earlier_open_request_not_counted", "2027-02-01T00:59:59+00:00", "", &ms, &pre, &post, &otherZero, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, dir := fixture(t)
			ctx := context.Background()
			reserveGo := func(id, at string) {
				t.Helper()
				l.now = func() time.Time { return instant(at) }
				l.newID = func() (string, error) { return id, nil }
				if _, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 20)); err != nil {
					t.Fatal(err)
				}
				var actual string
				if err := l.db.QueryRowContext(ctx, "SELECT at FROM requests WHERE id=?", id).Scan(&actual); err != nil || actual != at {
					t.Fatalf("persisted timestamp: %q, err=%v, want %q", actual, err, at)
				}
			}
			reserveGo("timeout", start)
			if updated, err := l.finish(ctx, "timeout", final{status: "unknown", reason: &reason, latencyMS: tc.latency}); err != nil || !updated {
				t.Fatalf("finish updated=%v err=%v", updated, err)
			}
			var frameConflict *string
			if tc.conflict {
				frameConflict = &conflict
			}
			if err := l.appendObservedFrames(ctx, "timeout", []frameEvidence{
				{frameNo: 1, kind: "usage", input: &input, output: &output, total: &total, cached: &zero, conflict: frameConflict, observedAtMS: &ms},
			}, evidenceSummary{}); err != nil {
				t.Fatal(err)
			}
			if err := l.replaceProbe(ctx, "timeout", probeSnapshot{preRemaining: tc.pre, postRemaining: tc.post, delta: &delta, otherCredits: tc.other, status: &ok}); err != nil {
				t.Fatal(err)
			}

			if tc.competingAt != "" {
				reserveGo("competitor", tc.competingAt)
				if tc.shared {
					if err := l.replaceProbe(ctx, "competitor", probeSnapshot{preRemaining: tc.pre, postRemaining: tc.post}); err != nil {
						t.Fatal(err)
					}
				}
				if tc.rewrite != "" {
					// Only negative controls deliberately simulate a future incompatible writer.
					c, err := l.db.connect(ctx)
					if err != nil {
						t.Fatal(err)
					}
					_, err = c.exec(ctx, "UPDATE requests SET at=? WHERE id='competitor'", tc.rewrite)
					c.close()
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			// No replacement snapshot: hand off exactly the Go-written database.
			for run := 0; run < 2; run++ {
				cmd := exec.Command("python3", "-I", "-B", "testdata/legacy_disposal_oracle.py", dir)
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("legacy oracle: %v\n%s", err, output)
				}
			}
			reopened, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(end) })
			if err != nil {
				t.Fatal(err)
			}
			var status string
			var consumed, prompt, completion sql.NullInt64
			var credits sql.NullFloat64
			var cache int
			err = reopened.db.QueryRowContext(ctx, `SELECT status,consumed,prompt_tokens,completion_tokens,credits,
				(SELECT COUNT(*) FROM request_cache WHERE request_id=requests.id) FROM requests WHERE id='timeout'`).
				Scan(&status, &consumed, &prompt, &completion, &credits, &cache)
			if err != nil || prompt.Valid || completion.Valid || cache != 0 {
				t.Fatalf("probe attribution must not synthesize token evidence: err=%v prompt=%v completion=%v cache=%d", err, prompt, completion, cache)
			}
			if tc.settles {
				if status != "settled" || !consumed.Valid || consumed.Int64 != delta || !credits.Valid || credits.Float64 != float64(delta) {
					t.Fatalf("want probe-only settlement: %s %v %v", status, consumed, credits)
				}
			} else if status != "unknown" || consumed.Valid || credits.Valid {
				t.Fatalf("want review with no charge: %s %v %v", status, consumed, credits)
			}
		})
	}
}
