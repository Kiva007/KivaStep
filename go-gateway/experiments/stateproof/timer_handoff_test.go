package stateproof

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fixtureLegacyTimer models scheduler admission, not systemd, cron, or a
// process-level lock. Its one active tick is a real pinned Python child.
type fixtureLegacyTimer struct {
	mu              sync.Mutex
	stopped, active bool
	drained         chan struct{}
}

func (s *fixtureLegacyTimer) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.active {
		return false
	}
	s.active = true
	return true
}

func (s *fixtureLegacyTimer) stop() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.stopped {
		s.stopped = true
		if !s.active {
			close(s.drained)
		}
	}
	return s.drained
}

func (s *fixtureLegacyTimer) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = false
	if s.stopped {
		close(s.drained)
	}
}

func timerLegacyCommand(ctx context.Context, dir, mode string) *exec.Cmd {
	return exec.CommandContext(ctx, "python3", "-I", "-B",
		"testdata/timer_handoff_legacy_fixture.py", dir, mode)
}

func requireTimerRequest(t *testing.T, l *ledger, id, status string, debit *int64) {
	t.Helper()
	var got string
	var consumed sql.NullInt64
	err := l.db.QueryRowContext(context.Background(),
		"SELECT status, consumed FROM requests WHERE id=?", id).Scan(&got, &consumed)
	if err != nil || got != status || (debit == nil && consumed.Valid) ||
		(debit != nil && (!consumed.Valid || consumed.Int64 != *debit)) {
		t.Fatalf("request %s status=%q debit=%v error=%v", id, got, consumed, err)
	}
}

func TestSyntheticTimerHandoffDrainsThenRunsBoundedGoSweep(t *testing.T) {
	l, dir := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	const legacyID = "go-timer-legacy-tick"
	why := "upstream_timeout"
	seedDisposalTarget(t, l, legacyID, firstMonth, final{status: "unknown", reason: &why})
	scheduler := fixtureLegacyTimer{drained: make(chan struct{})}
	if !scheduler.begin() {
		t.Fatal("legacy tick did not start")
	}
	cmd := timerLegacyCommand(ctx, dir, "hold")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	type tickExit struct {
		err    error
		output string
	}
	ready := make(chan string, 1)
	exited := make(chan tickExit, 1)
	go func() {
		reader := bufio.NewReader(stdout)
		line, _ := reader.ReadString('\n')
		ready <- strings.TrimSpace(line)
		tail, _ := io.ReadAll(reader)
		err := cmd.Wait()
		scheduler.finish()
		exited <- tickExit{err: err, output: line + string(tail)}
	}()
	select {
	case stage := <-ready:
		if stage != "legacy_tick_active" {
			t.Fatalf("legacy fixture stage: %q", stage)
		}
	case <-ctx.Done():
		t.Fatal("legacy tick never became active")
	}
	drained := scheduler.stop()
	if scheduler.begin() {
		t.Fatal("legacy timer admitted another tick after stop")
	}
	select {
	case <-drained:
		t.Fatal("handoff opened while the old job was active")
	default:
	}
	requireTimerRequest(t, l, legacyID, "unknown", nil)
	if _, err := io.WriteString(stdin, "continue\n"); err != nil {
		t.Fatal(err)
	}
	// The child reads one line, then exits. Wait owns pipe closure.
	select {
	case done := <-exited:
		if done.err != nil || !strings.Contains(done.output, "released 1 rows") {
			t.Fatalf("legacy tick exit: %v / %s", done.err, done.output)
		}
	case <-ctx.Done():
		t.Fatal("legacy tick did not exit")
	}
	select {
	case <-drained:
	default:
		t.Fatal("handoff never opened after old job exit")
	}
	if scheduler.begin() {
		t.Fatal("closed legacy scheduler reopened")
	}
	requireTimerRequest(t, l, legacyID, "released", nil)
	// The Go side writes only after the old tick has been waited/reaped.
	l, err = openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil {
		t.Fatal(err)
	}
	latency := int64(1000)
	seedDisposalTimeout(t, l, true, &latency, nil, validDisposalProbe())
	l.now = func() time.Time { return instant(firstMonth) }
	seedTrackedDispatch(t, l, dispatchProofReserved)
	seedTrackedDispatch(t, l, dispatchProofArmed)
	if p, err := l.armDispatch(ctx, dispatchProofArmed); err != nil || !p.take(dispatchProofArmed) {
		t.Fatalf("fixture intent: %v", err)
	}
	if err := l.recoverSynthetic(ctx); err != nil {
		t.Fatal(err)
	}

	cursor := int64(0)
	for i, want := range []disposalBatch{
		{scanned: 1, settled: 1}, {scanned: 1, released: 1}, {scanned: 1, review: 1},
	} {
		page, err := l.runDisposalBatch(ctx, cursor, 1)
		if err != nil || page.lastRowID <= cursor {
			t.Fatalf("page %d: %+v / %v", i, page, err)
		}
		cursor = page.lastRowID
		page.lastRowID = 0
		if page != want {
			t.Fatalf("page %d: %+v, want %+v", i, page, want)
		}
	}
	charged := int64(127)
	requireTimerRequest(t, l, timeoutFixtureID, "settled", &charged)
	requireDispatchState(t, l, dispatchProofReserved, "released", dispatchFinalized, nil)
	requireDispatchState(t, l, dispatchProofArmed, "unknown", dispatchSendIntent, nil)

	l, err = openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil {
		t.Fatal(err)
	}
	if err := l.recoverSynthetic(ctx); err != nil {
		t.Fatal(err)
	}
	page, err := l.runDisposalBatch(ctx, 0, 10)
	if err != nil || page.scanned != 1 || page.review != 1 || page.settled != 0 || page.released != 0 {
		t.Fatalf("restarted timer changed dispositions: %+v / %v", page, err)
	}
	var releases, settles int
	q := "SELECT count(CASE WHEN action='release' THEN 1 END),count(CASE WHEN action='auto_settle' THEN 1 END) FROM audit"
	if err := l.db.QueryRowContext(ctx, q).Scan(&releases, &settles); err != nil || releases != 2 || settles != 1 {
		t.Fatalf("audit totals release=%d settle=%d error=%v", releases, settles, err)
	}
	requireTimerRequest(t, l, timeoutFixtureID, "settled", &charged)
}

func TestSyntheticTimerRollbackGuardBlocksLegacyBeforeMutation(t *testing.T) {
	t.Run("tracked_unknown_keeps_whole_legacy_timer_off", func(t *testing.T) {
		l, dir := fixture(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		seedTrackedDispatch(t, l, dispatchProofArmed)
		if p, err := l.armDispatch(ctx, dispatchProofArmed); err != nil || !p.take(dispatchProofArmed) {
			t.Fatalf("fixture intent: %v", err)
		}
		if err := l.recoverSynthetic(ctx); err != nil {
			t.Fatal(err)
		}
		var vulnerable bool
		q := "SELECT EXISTS(SELECT 1 FROM requests r WHERE r.id=? AND r.status='unknown' AND r.probe_delta IS NULL AND r.upstream_request_id IS NULL AND NOT EXISTS (SELECT 1 FROM frame_observations f WHERE f.request_id=r.id AND f.kind='usage'))"
		if err := l.db.QueryRowContext(ctx, q, dispatchProofArmed).Scan(&vulnerable); err != nil || !vulnerable {
			t.Fatalf("expected exact common legacy release predicate, got %t / %v", vulnerable, err)
		}
		out, err := timerLegacyCommand(ctx, dir, "run").CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 78 ||
			!strings.Contains(string(out), "legacy_timer_must_stay_off") {
			t.Fatalf("legacy guard was not fail-closed: %v / %s", err, out)
		}
		requireDispatchState(t, l, dispatchProofArmed, "unknown", dispatchSendIntent, nil)
		if _, err := os.Lstat(filepath.Join(dir, "fixture-legacy-backup")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("blocked guard reached legacy backup: %v", err)
		}
		var releases int
		if err := l.db.QueryRowContext(ctx, "SELECT count(*) FROM audit WHERE action='release'").Scan(&releases); err != nil || releases != 0 {
			t.Fatalf("blocked legacy audit=%d error=%v", releases, err)
		}
	})
	t.Run("tracked_terminal_does_not_block_legacy_on_same_database", func(t *testing.T) {
		l, dir := fixture(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		seedTrackedDispatch(t, l, dispatchProofDone)
		if p, err := l.armDispatch(ctx, dispatchProofDone); err != nil || !p.take(dispatchProofDone) {
			t.Fatalf("fixture intent: %v", err)
		}
		debit := int64(13)
		if ok, err := l.finish(ctx, dispatchProofDone, final{status: "settled", consumed: &debit}); err != nil || !ok {
			t.Fatalf("terminal fixture: %t / %v", ok, err)
		}
		const legacyID = "go-timer-safe-legacy"
		why := "upstream_timeout"
		seedDisposalTarget(t, l, legacyID, firstMonth, final{status: "unknown", reason: &why})
		if out, err := timerLegacyCommand(ctx, dir, "run").CombinedOutput(); err != nil ||
			!strings.Contains(string(out), "released 1 rows") {
			t.Fatalf("legacy resume: %v / %s", err, out)
		}
		requireDispatchState(t, l, dispatchProofDone, "settled", dispatchFinalized, &debit)
		requireTimerRequest(t, l, legacyID, "released", nil)
	})
}
