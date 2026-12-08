package stateproof

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

const firstMonth = "2027-01-31T15:59:59+00:00"
const nextMonth = "2027-01-31T16:00:00+00:00"

func instant(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func oracleCmd(t *testing.T, mode, dir string, args ...string) *exec.Cmd {
	t.Helper()
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", append([]string{"testdata/oracle.py", mode, dir}, args...)...)
	cmd.Env = append(os.Environ(), "PYTHONPATH="+root, "PYTHONDONTWRITEBYTECODE=1")
	return cmd
}

func oracle(t *testing.T, mode, dir string, args ...string) []byte {
	t.Helper()
	data, err := oracleCmd(t, mode, dir, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("Python %s fixture: %v\n%s", mode, err, data)
	}
	return data
}

func fixture(t *testing.T) (*ledger, string) {
	t.Helper()
	dir := t.TempDir()
	oracle(t, "seed", dir)
	l, err := openSynthetic(context.Background(), dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil {
		t.Fatal(err)
	}
	return l, dir
}

type step struct {
	Op         string   `json:"op"`
	ID         string   `json:"id"`
	At         string   `json:"at"`
	Token      string   `json:"token"`
	Member     string   `json:"member"`
	Expect     string   `json:"expect"`
	Amount     int64    `json:"amount"`
	Client     *string  `json:"client"`
	Reasoning  *string  `json:"reasoning"`
	Status     string   `json:"status"`
	Consumed   *int64   `json:"consumed"`
	Prompt     *int64   `json:"prompt"`
	Completion *int64   `json:"completion"`
	Latency    *int64   `json:"latency_ms"`
	Credits    *float64 `json:"credits"`
	Cached     *int64   `json:"cached"`
	TTFT       *int64   `json:"ttft_ms"`
	Creation   *int64   `json:"cache_creation"`
	Observed   bool     `json:"usage_observed"`
	Reason     *string  `json:"reason"`
	Upstream   *string  `json:"upstream_id"`
	Timing     *string  `json:"timing"`
}

func explain(err error) string {
	if err == nil {
		return "ok"
	}
	var code rejection
	if errors.As(err, &code) {
		return fmt.Sprintf("%d:%s", code.HTTP, code.Code)
	}
	return err.Error()
}

func rsv(member, token string, credits int64) reservation {
	return reservation{member: member, token: token, model: "step-5", credits: credits}
}

func TestPythonGoldenFullRowAndSchemaParity(t *testing.T) {
	l, dir := fixture(t)
	ctx := context.Background()
	blob, err := os.ReadFile("testdata/plan.json")
	if err != nil {
		t.Fatal(err)
	}
	var steps []step
	if err := json.Unmarshal(blob, &steps); err != nil {
		t.Fatal(err)
	}

	at := firstMonth
	l.now = func() time.Time { return instant(at) }
	ret := make([]string, 0, len(steps))
	for _, s := range steps {
		var result string
		var e error
		switch s.Op {
		case "auth":
			result, e = l.authenticate(ctx, s.Token)
		case "reserve":
			member := s.Member
			if member == "" {
				member = "member-a"
			}
			l.newID = func() (string, error) { return s.ID, nil }
			request := rsv(member, s.Token, s.Amount)
			request.client, request.reasoning = s.Client, s.Reasoning
			result, e = l.reserve(ctx, request)
		case "finish":
			var changed bool
			changed, e = l.finish(ctx, s.ID, final{
				status: s.Status, consumed: s.Consumed, prompt: s.Prompt, completion: s.Completion,
				latencyMS: s.Latency, credits: s.Credits, cached: s.Cached, ttftMS: s.TTFT, cacheCreation: s.Creation,
				usageObserved: s.Observed, reason: s.Reason, upstreamID: s.Upstream, timing: s.Timing,
			})
			if e == nil && ((s.ID == "01" && s.Status == "released" || s.ID == "07") == changed) {
				t.Fatalf("unexpected idempotence for step %s: updated = %t", s.ID, changed)
			}
			result = "finish"
		case "clock":
			at = s.At
			result = "clock"
		case "recover":
			e = l.recoverSynthetic(ctx)
			result = "recover"
		case "rotate", "revoke":
			if err := json.Unmarshal(oracle(t, "mutation", dir, s.Op, at), &result); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unrecognized fixture action %q", s.Op)
		}
		if e != nil {
			result = explain(e)
		}
		if result != s.Expect {
			t.Fatalf("step %d %s %s got %q want %q", len(ret), s.Op, s.ID, result, s.Expect)
		}
		ret = append(ret, result)
	}
	var goSnapshot json.RawMessage
	if err := json.Unmarshal(oracle(t, "snapshot", dir), &goSnapshot); err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Outcomes []string
		Snapshot json.RawMessage
	}
	if err := json.Unmarshal(oracle(t, "gold", t.TempDir()), &expected); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ret, expected.Outcomes) {
		t.Fatal("outcomes diverged from Python")
	}
	if string(goSnapshot) != string(expected.Snapshot) {
		var actualTables, wantTables map[string]json.RawMessage
		_ = json.Unmarshal(goSnapshot, &actualTables)
		_ = json.Unmarshal(expected.Snapshot, &wantTables)
		for k, v := range wantTables {
			if string(v) == string(actualTables[k]) {
				continue
			}
			t.Errorf("%s differs\nPython: %s\nGo: %s", k, v, actualTables[k])
		}
		t.FailNow()
	}
	t.Logf("%d actions; requests/all fields, cache, schema, audit, members, normalized keys exactly equal", len(ret))
}

func TestConcurrentReserveAndDuplicateFinish(t *testing.T) {
	l, _ := fixture(t)
	ctx := context.Background()
	var expected []string
	if err := json.Unmarshal(oracle(t, "concurrent", t.TempDir()), &expected); err != nil {
		t.Fatal(err)
	}
	res := make(chan string, 12)
	ids := make(chan string, 12)
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Go(func() {
			id, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 25))
			res <- explain(err)
			if err == nil {
				ids <- id
			}
		})
	}
	wg.Wait()
	close(res)
	close(ids)
	var got []string
	for value := range res {
		got = append(got, value)
	}
	slices.Sort(got)
	if !slices.Equal(got, expected) {
		t.Fatalf("concurrency outcomes %v, Python %v", got, expected)
	}
	if len(ids) != 7 {
		t.Fatalf("wanted seven admitted transactions, got %d", len(ids))
	}
	id := <-ids
	changes := make(chan bool, 12)
	errs := make(chan error, 12)
	fifty := int64(50)
	for i := 0; i < 12; i++ {
		wg.Go(func() {
			ch, e := l.finish(ctx, id, final{status: "settled", consumed: &fifty})
			changes <- ch
			errs <- e
		})
	}
	wg.Wait()
	close(changes)
	close(errs)
	n := 0
	for ch := range changes {
		if ch {
			n++
		}
	}
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n != 1 {
		t.Fatalf("terminal transition applied %d times", n)
	}
	var total int64
	if err := l.db.QueryRowContext(ctx, "SELECT SUM(consumed) FROM requests WHERE id!='prior'").Scan(&total); err != nil || total != 50 {
		t.Fatalf("expected only one debit, got %d, %v", total, err)
	}
}

func TestImmediateLockReauthAndPeriodClock(t *testing.T) {
	l, dir := fixture(t)
	ctx := context.Background()
	// Authenticate outside the transaction, then revoke it in a different
	// write transaction before allowing the waiting reservation through.
	if _, err := l.authenticate(ctx, "ksm_fixture_a"); err != nil {
		t.Fatal(err)
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	started := make(chan struct{})
	l.now = func() time.Time { close(started); return instant(firstMonth) }
	res := make(chan error, 1)
	go func() { _, e := l.reserve(ctx, rsv("member-a", "ksm_fixture_a", 1)); res <- e }()
	<-started
	select {
	case e := <-res:
		t.Fatalf("reservation bypassed write lock: %v", e)
	case <-time.After(25 * time.Millisecond):
	}
	if _, err = tx.ExecContext(ctx, "UPDATE member_keys SET enabled=0 WHERE id='key-a'"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if e := <-res; !errors.Is(e, denied) {
		t.Fatalf("no transaction reauth: %v", e)
	}

	started = make(chan struct{})
	l.now = func() time.Time {
		select {
		case <-started:
			return instant(nextMonth)
		default:
			close(started)
			return instant(firstMonth)
		}
	}
	second, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Rollback()
	l.newID = func() (string, error) { return "boundary", nil }
	go func() { _, e := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 1)); res <- e }()
	<-started
	select {
	case e := <-res:
		t.Fatalf("boundary reservation bypassed write lock: %v", e)
	case <-time.After(25 * time.Millisecond):
	}
	if err := second.Commit(); err != nil {
		t.Fatal(err)
	}
	if e := <-res; e != nil {
		t.Fatal(e)
	}
	var period, at string
	err = l.db.QueryRowContext(ctx, "SELECT period,at FROM requests WHERE id='boundary'").Scan(&period, &at)
	if err != nil || period != "2027-01" || at != nextMonth {
		t.Fatalf("unexpected cross-lock sampling, got %s/%s %v", period, at, err)
	}
	var expected []string
	if err := json.Unmarshal(oracle(t, "boundary", dir), &expected); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(expected, []string{period, at}) {
		t.Fatalf("writer clock differs: %v", expected)
	}
}

func TestDriverPinBusyTimeoutAndForeignKeysPerConnection(t *testing.T) {
	l, dir := fixture(t)
	ctx := context.Background()
	var options, mode string
	conn, err := l.db.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	for _, q := range []struct {
		str string
		dst *string
	}{
		{"SELECT group_concat(compile_options, ',') FROM pragma_compile_options", &options},
		{"PRAGMA journal_mode", &mode},
	} {
		if err = conn.sqlQuery(ctx, q.str).Scan(q.dst); err != nil {
			t.Fatal(err)
		}
	}
	var version, source string
	if err := conn.sqlQuery(ctx, "SELECT sqlite_version(),sqlite_source_id()").Scan(&version, &source); err != nil {
		t.Fatal(err)
	}
	t.Logf("Go SQLite %s, source_id=%s, journal=%s, compile=%s", version, source, mode, options)
	t.Logf("Python SQLite: %s", oracle(t, "details", dir))
	short, err := openSynthetic(ctx, dir, 70*time.Millisecond, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	// The SQLite callback counts requested sleeps, not measured elapsed
	// time; its VFS sleep can return early if interrupted. The exact
	// configured budget (below) must not be treated as a wall-time floor.
	busyCtx, cancelBusy := context.WithTimeout(ctx, 2*time.Second)
	busyStart := time.Now()
	_, err = short.reserve(busyCtx, rsv("member-a", "ksm_fixture_b", 1))
	cancelBusy()
	if !errors.Is(err, sqliteError(sqliteBusy)) {
		t.Fatalf("held writer did not return SQLITE_BUSY: %v", err)
	}
	t.Logf("SQLite BUSY with 70ms configured budget after %s (diagnostic only)", time.Since(busyStart))
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		db, err := short.db.connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var fk, wait int64
		if err = db.sqlQuery(ctx, "PRAGMA foreign_keys").Scan(&fk); err != nil {
			t.Fatal(err)
		}
		if err = db.sqlQuery(ctx, "PRAGMA busy_timeout").Scan(&wait); err != nil {
			t.Fatal(err)
		}
		if fk != 1 || wait != 70 {
			t.Fatalf("pragma not applied per connection: %d/%d", fk, wait)
		}
		if _, err = db.exec(ctx, "INSERT INTO request_cache VALUES ('nonexistent',0)"); err == nil {
			t.Fatal("foreign key failed open")
		}
		db.close()
	}
}

func TestPositiveBusyTimeoutRetriesUntilWriterUnlocks(t *testing.T) {
	l, dir := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	lock, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	// Both connections start with the same verified, actively held lock.
	// Turn off busy retry on the negative control only; defaults aren't changed.
	noWait := &sqlite{file: l.db.file, busyMS: 0}
	if got, err := noWait.BeginTx(ctx, nil); !errors.Is(err, sqliteError(sqliteBusy)) {
		if got != nil {
			_ = got.Rollback()
		}
		t.Fatalf("zero-busy control did not report the competing writer: %v", err)
	}

	waiter, err := openSynthetic(ctx, dir, 750*time.Millisecond, l.now)
	if err != nil {
		t.Fatal(err)
	}
	// Open the competitor's physical connection before launching BeginTx.
	// Its next operation attempts the real immediate lock, not file setup.
	conn, err := waiter.db.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	type acquired struct {
		txn *sql.Tx
		err error
	}
	aboutToBegin := make(chan struct{})
	done := make(chan acquired, 1)
	go func() {
		close(aboutToBegin)
		txn, err := conn.conn.BeginTx(ctx, nil)
		done <- acquired{txn, err}
	}()
	<-aboutToBegin
	select {
	case got := <-done:
		if got.txn != nil {
			_ = got.txn.Rollback()
		}
		t.Fatalf("competitor returned before unlocking existing writer: %v", got.err)
	case <-time.After(25 * time.Millisecond):
	}
	if err := lock.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("configured retry did not acquire the newly released lock: %v", got.err)
		}
		if err := got.txn.Rollback(); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("competing transaction did not acquire after release")
	}
}

func TestRollbackOnCacheConstraintAndCrashRestart(t *testing.T) {
	l, dir := fixture(t)
	ctx := context.Background()
	l.newID = func() (string, error) { return "restart", nil }
	if _, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 61)); err != nil {
		t.Fatal(err)
	}
	lock, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = lock.ExecContext(ctx, "CREATE TRIGGER stop_cache BEFORE INSERT ON request_cache WHEN NEW.request_id='restart' BEGIN SELECT RAISE(ABORT, 'synthetic breakpoint'); END"); err != nil {
		t.Fatal(err)
	}
	if err = lock.Commit(); err != nil {
		t.Fatal(err)
	}
	c, e, p := int64(51), int64(0), int64(6)
	if changed, err := l.finish(ctx, "restart", final{status: "settled", consumed: &c, cached: &e, prompt: &p}); err == nil || changed {
		t.Fatalf("expected trigger rollback, got %t/ %v", changed, err)
	}
	assertRestart := func(status string) {
		t.Helper()
		var actual string
		var reserved int64
		var consumed sql.NullInt64
		if err := l.db.QueryRowContext(ctx, "SELECT status,reserved,consumed FROM requests WHERE id='restart'").Scan(&actual, &reserved, &consumed); err != nil {
			t.Fatal(err)
		}
		if actual != status || reserved != 61 || consumed.Valid {
			t.Fatalf("restart row %s,%d,%v", actual, reserved, consumed)
		}
	}
	assertRestart("inflight")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSyntheticCrashChild$")
	cmd.Env = append(os.Environ(), "KIVASTEP_STATEPROOF_CRASH_FIXTURE="+dir)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 77 {
		t.Fatalf("crash fixture did not hit breakpoint: %v %s", err, out)
	}
	// Kernel released the old lock. An uncommitted partial debit must not
	// be present, and a committed reservation survives process death.
	assertRestart("inflight")
	var n int64
	if err := l.db.QueryRowContext(ctx, "SELECT count(*) FROM request_cache WHERE request_id='restart'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("stray metadata %d %v", n, err)
	}
	if err := l.recoverSynthetic(ctx); err != nil {
		t.Fatal(err)
	}
	assertRestart("unknown")
	if changed, err := l.finish(ctx, "restart", final{status: "settled", consumed: &c}); err != nil || changed {
		t.Fatalf("terminal after restart rewrote old unknown: %t %v", changed, err)
	}
	// Independent Python writer: the same transaction dies in another process
	// before commit and then startup recovery keeps the committed hold.
	pd := t.TempDir()
	pout, err := oracleCmd(t, "crash", pd).CombinedOutput()
	if !errors.As(err, &exit) || exit.ExitCode() != 77 {
		t.Fatalf("Python crash fixture did not hit breakpoint: %v %s", err, pout)
	}
	oracle(t, "recover", pd)
	pythonDB, err := openSynthetic(ctx, pd, defaultBusy, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	var pyStatus string
	var pyHold int64
	var pyDebit sql.NullInt64
	if err := pythonDB.db.QueryRowContext(ctx, "SELECT status,reserved,consumed FROM requests WHERE id='restart'").Scan(&pyStatus, &pyHold, &pyDebit); err != nil || pyStatus != "unknown" || pyHold != 61 || pyDebit.Valid {
		t.Fatalf("Python restart row differs: %s/%d/%v (%v)", pyStatus, pyHold, pyDebit, err)
	}
}

func TestSyntheticCrashChild(t *testing.T) {
	dir := os.Getenv("KIVASTEP_STATEPROOF_CRASH_FIXTURE")
	if dir == "" {
		t.Skip("subprocess crash harness only")
	}
	ctx := context.Background()
	l, err := openSynthetic(ctx, dir, defaultBusy, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, "UPDATE requests SET status='settled',consumed=999 WHERE id='restart'"); err != nil {
		t.Fatal(err)
	}
	os.Exit(77) // bypass SQLite rollback/close to model a killed writer
}

func TestUnmarkedOrSymlinkStateNeverOpens(t *testing.T) {
	l, dir := fixture(t)
	_ = l
	newDir := t.TempDir()
	if _, err := openSynthetic(context.Background(), newDir, defaultBusy, time.Now); !errors.Is(err, errNotSynthetic) {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newDir, ".kivastep-stateproof"), []byte(syntheticSentinel), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "state.sqlite"), filepath.Join(newDir, "state.sqlite")); err != nil {
		t.Fatal(err)
	}
	if _, err := openSynthetic(context.Background(), newDir, defaultBusy, time.Now); !errors.Is(err, errNotSynthetic) {
		t.Fatal(err)
	}
}

func TestExistingWALIsNotChangedByGo(t *testing.T) {
	l, dir := fixture(t)
	ctx := context.Background()
	var mode string
	if err := l.db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("could not prepare WAL fixture: %s %v", mode, err)
	}
	reopen, err := openSynthetic(ctx, dir, defaultBusy, l.now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reopen.reserve(ctx, rsv("member-a", "ksm_fixture_b", 1)); err != nil {
		t.Fatal(err)
	}
	if err := reopen.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("proof changed inherited WAL mode: %s %v", mode, err)
	}
	var detail struct {
		Mode string `json:"journal_mode"`
	}
	if err := json.Unmarshal(oracle(t, "details", dir), &detail); err != nil || detail.Mode != "wal" {
		t.Fatalf("Python could not read the same WAL state: %s %v", detail.Mode, err)
	}
}
