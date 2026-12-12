//go:build linux

package stateproof

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

const writerChildMode = "KIVASTEP_STATEPROOF_WRITER_CHILD"
const writerChildDir = "KIVASTEP_STATEPROOF_WRITER_DIR"

func writerFixtureNow() time.Time { return instant(firstMonth) }

func TestSyntheticWriterLeaseChild(t *testing.T) {
	mode := os.Getenv(writerChildMode)
	if mode == "" {
		t.Skip("subprocess helper")
	}
	dir := os.Getenv(writerChildDir)
	ctx := context.Background()
	called := false
	err := withSyntheticWriter(ctx, dir, defaultBusy, writerFixtureNow, func(l *ledger) error {
		called = true
		if mode == "contend" {
			return errors.New("contending writer opened the ledger")
		}
		if mode == "hold" {
			l.newID = func() (string, error) { return "writer-first", nil }
			if _, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 21)); err != nil {
				return err
			}
			fmt.Fprintln(os.Stdout, "WRITER_READY")
			_, err := io.ReadAll(os.Stdin)
			return err
		}
		if mode != "resume" {
			return errors.New("unexpected helper mode")
		}
		var reserved int64
		if err := l.db.QueryRowContext(ctx, "SELECT reserved FROM requests WHERE id='writer-first'").Scan(&reserved); err != nil {
			return err
		}
		if reserved != 21 {
			return fmt.Errorf("did not reopen current ledger: got reserved=%d", reserved)
		}
		l.newID = func() (string, error) { return "writer-second", nil }
		_, err := l.reserve(ctx, rsv("member-a", "ksm_fixture_b", 22))
		return err
	})
	if mode == "contend" {
		if called || !errors.Is(err, errSyntheticWriterBusy) {
			t.Fatalf("contender invoked work=%t error=%v", called, err)
		}
		return
	}
	if !called || err != nil {
		t.Fatalf("mode=%s called=%t error=%v", mode, called, err)
	}
}

func TestSyntheticWriterLeaseAcrossProcesses(t *testing.T) {
	for _, crash := range []bool{false, true} {
		name := "orderly"
		if crash {
			name = "process_death"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			oracle(t, "seed", dir)
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			child := func(mode string) *exec.Cmd {
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSyntheticWriterLeaseChild$")
				cmd.Env = append(os.Environ(), writerChildMode+"="+mode, writerChildDir+"="+dir)
				return cmd
			}
			first := child("hold")
			out, err := first.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			in, err := first.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer in.Close()
			var stderr bytes.Buffer
			first.Stderr = &stderr
			if err := first.Start(); err != nil {
				t.Fatal(err)
			}
			waited := false
			defer func() {
				if !waited {
					_ = first.Process.Kill()
					_ = first.Wait()
				}
			}()
			reader := bufio.NewReader(out)
			line, err := reader.ReadString('\n')
			if err != nil || line != "WRITER_READY\n" {
				t.Fatalf("first writer readiness=%q error=%v", line, err)
			}
			lockPath := filepath.Join(dir, syntheticWriterLock)
			before, err := os.Stat(lockPath)
			if err != nil {
				t.Fatal(err)
			}

			// The holder has committed and is idle with no SQLite connection
			// open. Remove the pathname until the contender returns: if it
			// goes anywhere near openSynthetic, it cannot return writer-busy.
			db := filepath.Join(dir, "state.sqlite")
			away := filepath.Join(dir, "fixture-paused.sqlite")
			if err := os.Rename(db, away); err != nil {
				t.Fatal(err)
			}
			proof, contendErr := child("contend").CombinedOutput()
			if err := os.Rename(away, db); err != nil {
				t.Fatal(err)
			}
			if contendErr != nil {
				t.Fatalf("contending writer: %v\n%s", contendErr, proof)
			}
			if crash {
				if err := first.Process.Kill(); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := in.Close(); err != nil {
					t.Fatal(err)
				}
			}
			rest, _ := io.ReadAll(reader)
			err = first.Wait()
			waited = true
			if crash == (err == nil) {
				t.Fatalf("holder exit=%v crash=%t\n%s\n%s", err, crash, rest, stderr.String())
			}
			proof, err = child("resume").CombinedOutput()
			if err != nil {
				t.Fatalf("resuming writer: %v\n%s", err, proof)
			}
			after, err := os.Stat(lockPath)
			if err != nil || !os.SameFile(before, after) {
				t.Fatalf("stable lock inode replaced: %v", err)
			}
			err = withSyntheticWriter(ctx, dir, defaultBusy, writerFixtureNow, func(l *ledger) error {
				var n, amount int64
				if err := l.db.QueryRowContext(ctx, "SELECT count(*), sum(reserved) FROM requests WHERE id IN ('writer-first','writer-second')").Scan(&n, &amount); err != nil {
					return err
				}
				if n != 2 || amount != 43 {
					return fmt.Errorf("unexpected surviving rows=%d hold=%d", n, amount)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSyntheticWriterLeaseRejectsUnsafePaths(t *testing.T) {
	ctx := context.Background()
	never := func(*ledger) error {
		t.Error("unsafe path invoked writer")
		return nil
	}
	open := func(dir string) error { return withSyntheticWriter(ctx, dir, defaultBusy, writerFixtureNow, never) }
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := open(dir); !errors.Is(err, errNotSynthetic) {
		t.Fatalf("unmarked directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, syntheticWriterLock)); !os.IsNotExist(err) {
		t.Fatalf("created lock in unmarked directory: %v", err)
	}

	oracle(t, "seed", dir)
	marker := filepath.Join(dir, ".kivastep-stateproof")
	markerInfo, err := os.Stat(marker)
	if err != nil {
		t.Fatal(err)
	}
	if markerInfo.Mode().Perm() != 0o600 {
		t.Fatalf("fixture marker permissions: %o", markerInfo.Mode().Perm())
	}
	if err := os.Chmod(marker, 0o660); err != nil {
		t.Fatal(err)
	}
	if err := open(dir); !errors.Is(err, errNotSynthetic) {
		t.Fatalf("group-writable marker: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, syntheticWriterLock)); !os.IsNotExist(err) {
		t.Fatalf("created lock with a group-writable marker: %v", err)
	}
	if err := os.Chmod(marker, 0o600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	if err := open(alias); !errors.Is(err, errSyntheticWriterPath) {
		t.Fatalf("symlink directory: %v", err)
	}
	db := filepath.Join(dir, "state.sqlite")
	lock := filepath.Join(dir, syntheticWriterLock)
	assertRejected := func(path string) {
		t.Helper()
		if err := open(dir); !errors.Is(err, errSyntheticWriterPath) {
			t.Fatalf("unsafe %s: %v", filepath.Base(path), err)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(db, lock); err != nil {
		t.Fatal(err)
	}
	assertRejected(lock)
	if err := os.Link(db, lock); err != nil {
		t.Fatal(err)
	}
	assertRejected(lock)
	if err := os.WriteFile(lock, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(lock, 0o644); err != nil {
		t.Fatal(err)
	}
	assertRejected(lock)
	wal := db + "-wal"
	if err := os.Remove(wal); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := os.Symlink(db, wal); err != nil {
		t.Fatal(err)
	}
	assertRejected(wal)
	if err := os.Chmod(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := open(dir); !errors.Is(err, errSyntheticWriterPath) {
		t.Fatalf("non-private directory: %v", err)
	}
}
