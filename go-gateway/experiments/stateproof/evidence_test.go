package stateproof

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type observedFixture struct {
	No       int64   `json:"frame_no"`
	Kind     string  `json:"kind"`
	Input    *int64  `json:"usage_input"`
	Output   *int64  `json:"usage_output"`
	Total    *int64  `json:"usage_total"`
	Cached   *int64  `json:"usage_cached"`
	PrevIn   *int64  `json:"prev_input"`
	PrevOut  *int64  `json:"prev_output"`
	PrevHit  *int64  `json:"prev_cached"`
	Code     *string `json:"conflict_code"`
	Response *string `json:"resp_id"`
	Model    *string `json:"model"`
	At       *int64  `json:"observed_at_ms"`
}

type evidenceStep struct {
	Op       string            `json:"op"`
	ID       string            `json:"id"`
	At       string            `json:"at"`
	Terminal string            `json:"terminal"`
	Consumed *int64            `json:"consumed"`
	Credits  *float64          `json:"credits"`
	Prompt   *int64            `json:"prompt"`
	Output   *int64            `json:"completion"`
	Cached   *int64            `json:"cached"`
	Creation *int64            `json:"creation"`
	Observed bool              `json:"usage_observed"`
	Reason   *string           `json:"reason"`
	Timing   *string           `json:"timing_json"`
	In       *int64            `json:"inbound"`
	Out      *int64            `json:"outbound"`
	Pre      *int64            `json:"pre_remaining"`
	Post     *int64            `json:"post_remaining"`
	PreAt    *int64            `json:"pre_at"`
	PostAt   *int64            `json:"post_at"`
	Delta    *int64            `json:"delta"`
	Other    *float64          `json:"other"`
	Probe    *string           `json:"status"`
	Frames   []observedFixture `json:"frames"`
	Summary  struct {
		Text     *int64  `json:"text"`
		Usage    *int64  `json:"usage"`
		Frames   *int64  `json:"frames"`
		Skipped  *int64  `json:"text_skipped"`
		Done     bool    `json:"done"`
		Conflict *string `json:"conflict"`
	} `json:"summary"`
	Start  string  `json:"start"`
	End    string  `json:"end"`
	Value  float64 `json:"want"`
	Change bool    `json:"changed"`
}

func evidenceOracle(t *testing.T, mode, dir string) []byte {
	t.Helper()
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "testdata/evidence_oracle.py", mode, dir)
	cmd.Env = append(os.Environ(), "PYTHONPATH="+root, "PYTHONDONTWRITEBYTECODE=1")
	data, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("synthetic Python evidence %s: %v\n%s", mode, err, data)
	}
	return data
}

func TestEvidenceOperationsAgainstCanonicalPythonRows(t *testing.T) {
	l, dir := fixture(t)
	admin, err := newAdminProof(l, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	at := instant("2027-01-31T15:59:59.123456+00:00")
	l.now = func() time.Time { return at }
	data, err := os.ReadFile("testdata/evidence_plan.json")
	if err != nil {
		t.Fatal(err)
	}
	var steps []evidenceStep
	if err = json.Unmarshal(data, &steps); err != nil {
		t.Fatal(err)
	}
	for i, step := range steps {
		id := step.ID
		var err error
		switch step.Op {
		case "reserve":
			l.newID = func() (string, error) { return id, nil }
			_, err = l.reserve(ctx, rsv("member-x", "ksm_fixture_x", 10))
		case "finish":
			_, err = l.finish(ctx, id, final{status: step.Terminal, consumed: step.Consumed,
				prompt: step.Prompt, completion: step.Output, cached: step.Cached, cacheCreation: step.Creation,
				credits: step.Credits, usageObserved: step.Observed, reason: step.Reason, timing: step.Timing})
		case "timing":
			err = l.patchTiming(ctx, id, ioTiming{step.In, step.Out})
		case "probe":
			err = l.replaceProbe(ctx, id, probeSnapshot{step.Pre, step.Post, step.PreAt, step.PostAt, step.Delta, step.Other, step.Probe})
			if i == 8 {
				var pre, post, delta sql.NullInt64
				var other sql.NullFloat64
				var state sql.NullString
				e := l.db.QueryRowContext(ctx, `SELECT probe_pre_remaining,probe_post_remaining,probe_delta,
probe_other_credits,probe_status FROM requests WHERE id='target'`).Scan(&pre, &post, &delta, &other, &state)
				if e != nil || !pre.Valid || pre.Int64 != -10 || !delta.Valid || delta.Int64 != -2 ||
					post.Valid || other.Valid || state.Valid {
					t.Fatal("probe replacement failed to clear omitted or invalid fields")
				}
			}
		case "frames":
			f := make([]frameEvidence, 0, len(step.Frames))
			for _, e := range step.Frames {
				f = append(f, frameEvidence{e.No, e.Kind, e.Input, e.Output, e.Total, e.Cached, e.PrevIn, e.PrevOut, e.PrevHit,
					e.Code, e.Response, e.Model, e.At})
			}
			s := step.Summary
			err = l.appendObservedFrames(ctx, id, f, evidenceSummary{s.Text, s.Usage, s.Frames, s.Skipped, s.Done, s.Conflict})
		case "clock":
			at = instant(step.At)
		case "window":
			var v float64
			v, err = l.descriptiveWindow(ctx, step.Start, step.End, id)
			if v != step.Value {
				t.Fatalf("inclusive window mismatch: got %g expected %g", v, step.Value)
			}
		case "release":
			var change bool
			change, err = admin.manualRelease(ctx, principal{isAdmin: true}, id)
			if change != step.Change {
				t.Fatalf("manual release mismatch for %s: %v", id, change)
			}
		default:
			t.Fatalf("unknown synthetic action: %s", step.Op)
		}
		if err != nil {
			t.Fatalf("step %d %s %s: %v", i, step.Op, id, err)
		}
	}
	pydir := t.TempDir()
	oracle(t, "seed", pydir)
	want := evidenceOracle(t, "gold", pydir)
	actual := evidenceOracle(t, "snapshot", dir)
	if !bytes.Equal(want, actual) {
		var a, b map[string]json.RawMessage
		_ = json.Unmarshal(want, &a)
		_ = json.Unmarshal(actual, &b)
		for key, v := range a {
			if !bytes.Equal(v, b[key]) {
				t.Errorf("synthetic differential mismatch in %s", key)
			}
		}
		t.FailNow()
	}
	t.Logf("%d evidence workflow steps; exact request/cache/audit/frame/schema snapshots match Python", len(steps))
}

func TestFrameBatchValidationConstraintsAndReplay(t *testing.T) {
	l, _ := fixture(t)
	ctx := context.Background()
	id, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 80))
	if err != nil {
		t.Fatal(err)
	}
	stamp := pointer(int64(123))
	valid := frameEvidence{frameNo: 1, kind: "text", observedAtMS: stamp}
	tests := []struct {
		name  string
		frame frameEvidence
		match error
	}{
		{"kind", frameEvidence{frameNo: 2, kind: "summary", observedAtMS: stamp}, errFrameKind},
		{"id", frameEvidence{frameNo: 2, kind: "done", responseID: pointer("contains space"), observedAtMS: stamp}, errFrameIdentifier},
		{"model", frameEvidence{frameNo: 2, kind: "done", model: pointer("非标"), observedAtMS: stamp}, errFrameIdentifier},
		{"conflict", frameEvidence{frameNo: 2, kind: "usage", conflict: pointer("usage_change, "), observedAtMS: stamp}, errFrameConflict},
		{"missing timestamp", frameEvidence{frameNo: 2, kind: "usage"}, sqliteError(1299)},
		{"duplicate input", valid, sqliteError(1555)},
		{"summary key collision", frameEvidence{frameNo: 0, kind: "invalid", observedAtMS: stamp}, sqliteError(1555)},
	}
	frameCount := func() int {
		var count int
		if err := l.db.QueryRowContext(ctx, "SELECT count(*) FROM frame_observations WHERE request_id=?", id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	for _, c := range tests {
		t.Run(c.name, func(t *testing.T) {
			err := l.appendObservedFrames(ctx, id, []frameEvidence{valid, c.frame}, evidenceSummary{})
			mustError(t, err, c.match)
			if frameCount() != 0 {
				t.Fatal("bad second row left inserted first row")
			}
		})
	}
	if err := l.appendObservedFrames(ctx, id, nil, evidenceSummary{conflict: pointer("")}); !errors.Is(err, errFrameConflict) {
		t.Fatal("empty summary conflict accepted")
	}
	if err := l.appendObservedFrames(ctx, "vanished", nil, evidenceSummary{}); !errors.Is(err, sqliteError(787)) {
		t.Fatal("foreign key not enforced on frame summary")
	}
	dir := t.TempDir()
	oracle(t, "seed", dir)
	var baseline map[string]string
	if err := json.Unmarshal(evidenceOracle(t, "bad_frames", dir), &baseline); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"kind": errFrameKind.Error(), "id": errFrameIdentifier.Error(), "model": errFrameIdentifier.Error(),
		"conflict": errFrameConflict.Error(), "empty summary conflict": errFrameConflict.Error(),
		"missing timestamp": "SQLITE_CONSTRAINT_NOTNULL", "duplicate input": "SQLITE_CONSTRAINT_PRIMARYKEY",
		"summary key collision": "SQLITE_CONSTRAINT_PRIMARYKEY", "missing request": "SQLITE_CONSTRAINT_FOREIGNKEY",
	}
	for field, e := range want {
		if baseline[field] != e {
			t.Fatalf("Python frame rejection %s = %q, expected %q", field, baseline[field], e)
		}
	}
	if err := l.appendObservedFrames(ctx, id, []frameEvidence{valid}, evidenceSummary{}); err != nil {
		t.Fatal(err)
	}
	if frameCount() != 2 {
		t.Fatal("first write did not create exactly one summary")
	}
	if err := l.appendObservedFrames(ctx, id, []frameEvidence{valid}, evidenceSummary{done: true}); !errors.Is(err, sqliteError(1555)) {
		t.Fatal("replay did not fail on duplicate identity")
	}
	if frameCount() != 2 {
		t.Fatal("duplicate replay changed frames")
	}
	var done int
	if err := l.db.QueryRowContext(ctx, "SELECT usage_cached FROM frame_observations WHERE request_id=? AND frame_no=0", id).Scan(&done); err != nil || done != 0 {
		t.Fatal("replay replaced summary")
	}
}

func TestEvidenceWritesNeverMutateSettlementAdmissionOrOtherRows(t *testing.T) {
	l, _ := fixture(t)
	ctx := context.Background()
	id, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 150))
	if err != nil {
		t.Fatal(err)
	}
	got, err := l.finish(ctx, id, final{status: "settled", consumed: pointer(int64(170))})
	if err != nil || !got {
		t.Fatal("could not settle over hold")
	}
	negative, nan := int64(-1), math.NaN()
	if err := l.patchTiming(ctx, id, ioTiming{&negative, nil}); err != nil {
		t.Fatal(err)
	}
	if err := l.replaceProbe(ctx, id, probeSnapshot{delta: pointer(int64(90000000)), otherCredits: &nan, status: pointer(" !!! ")}); err != nil {
		t.Fatal(err)
	}
	if err := l.appendObservedFrames(ctx, id, nil, evidenceSummary{}); err != nil {
		t.Fatal(err)
	}
	var status string
	var debit, hold int64
	var probe sql.NullInt64
	var other sql.NullFloat64
	var name sql.NullString
	err = l.db.QueryRowContext(ctx, `SELECT status,reserved,consumed,probe_delta,probe_other_credits,probe_status
FROM requests WHERE id=?`, id).Scan(&status, &hold, &debit, &probe, &other, &name)
	if err != nil || status != "settled" || hold != 150 || debit != 170 || probe.Int64 != 90000000 || other.Valid || name.Valid {
		t.Fatal("evidence changed actual admission/settlement or persisted invalid metadata")
	}
	_, err = l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 21))
	mustError(t, err, memberBudget) // old 10 + actual 170 + wanted 21
}

func TestManualReleaseScopedAtomicAndExactlyOnce(t *testing.T) {
	a, _ := adminFixture(t)
	ctx := context.Background()
	p := principal{isAdmin: true}
	id, err := a.state.reserve(ctx, rsv("member-a", "ksm_fixture_b", 110))
	if err != nil {
		t.Fatal(err)
	}
	allowed, err := a.manualRelease(ctx, p, id)
	if err != nil || allowed {
		t.Fatal("inflight release succeeded")
	}
	_, err = a.state.finish(ctx, id, final{status: "unknown"})
	mustError(t, err, nil)
	allowed, err = a.manualRelease(ctx, principal{member: "member-a"}, id)
	mustError(t, err, adminOnly)
	if allowed {
		t.Fatal("member released unknown hold")
	}
	txn, err := a.state.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Rollback()
	if _, err = txn.ExecContext(ctx, `CREATE TRIGGER release_error BEFORE INSERT ON audit
WHEN NEW.action='release' BEGIN SELECT RAISE(ABORT,'synthetic breakpoint'); END`); err != nil {
		t.Fatal(err)
	}
	mustError(t, txn.Commit(), nil)
	if b, err := a.manualRelease(ctx, p, id); b || !errors.Is(err, adminStorageFailure) {
		t.Fatal("release escaped audit failure")
	}
	var status string
	if err = a.state.db.QueryRowContext(ctx, "SELECT status FROM requests WHERE id=?", id).Scan(&status); err != nil || status != "unknown" {
		t.Fatal("release left a half transition")
	}
	if _, err = a.state.reserve(ctx, rsv("member-a", "ksm_fixture_b", 81)); !errors.Is(err, memberBudget) {
		t.Fatal("rolled back release lost hold")
	}
	txn, err = a.state.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Rollback()
	if _, err = txn.ExecContext(ctx, "DROP TRIGGER release_error"); err != nil {
		t.Fatal(err)
	}
	mustError(t, txn.Commit(), nil)
	changed, errCh := make(chan bool, 8), make(chan error, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { b, e := a.manualRelease(ctx, p, id); changed <- b; errCh <- e })
	}
	wg.Wait()
	close(changed)
	close(errCh)
	total := 0
	for b := range changed {
		if b {
			total++
		}
	}
	for e := range errCh {
		mustError(t, e, nil)
	}
	var audit int
	if err = a.state.db.QueryRowContext(ctx, "SELECT count(*) FROM audit WHERE action='release' AND member_id='member-a'").Scan(&audit); err != nil || total != 1 || audit != 1 {
		t.Fatalf("release/audit exactly once failed: %d/%d %v", total, audit, err)
	}
	_, err = a.state.reserve(ctx, rsv("member-a", "ksm_fixture_b", 81))
	mustError(t, err, nil)
}
