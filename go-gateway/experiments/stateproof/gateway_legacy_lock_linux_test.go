//go:build linux

package stateproof

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const legacyGatewayHash = "a4626eb4d01b26759e7244ee30a80e47e001c43024222b3e03a03625c349921a"

func TestSyntheticGatewayFencesPinnedPython(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("fixture executable refuses root")
	}
	fixture := os.Getenv("KIVASTEP_LEGACY_LEDGER_FIXTURE")
	if fixture == "" {
		t.Skip("requires pinned Python gateway checkout")
	}
	legacy := filepath.Join(filepath.Dir(fixture), "gateway.py")
	data, err := os.ReadFile(legacy)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(data)) != legacyGatewayHash {
		t.Fatalf("legacy Python gateway provenance mismatch: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	exe := filepath.Join(t.TempDir(), "kivastep-go-fixture")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", exe, "./cmd/kivastep-go-fixture").CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, out)
	}
	dir, err := os.MkdirTemp("/tmp", fixtureTempPrefix)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	oracle(t, "seed", dir)

	dbPath := filepath.Join(dir, "state.sqlite")
	lockPath := filepath.Join(dir, legacyGatewayLock)
	ready := filepath.Join(dir, "python-ready")
	admin := filepath.Join(dir, "synthetic-panel-password")
	key := filepath.Join(dir, "synthetic-upstream-key")
	for path, value := range map[string]string{admin: FixtureAdminPassword + "\n", key: FixtureProviderKey + "\n"} {
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("boot/lease test unexpectedly touched upstream: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(503)
	}))
	defer origin.Close()
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: origin.Certificate().Raw})
	if err := os.WriteFile(filepath.Join(dir, fixtureCertificate), certificate, 0o600); err != nil {
		t.Fatal(err)
	}
	dbBefore, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	goCmd := func() *exec.Cmd {
		return exec.CommandContext(ctx, exe, "-state-dir", dir, "-mock", strings.TrimPrefix(origin.URL, "https://"))
	}
	pythonCmd := func() *exec.Cmd {
		cmd := exec.CommandContext(ctx, "python3", "-B", legacy, "--port", "0",
			"--state", dbPath, "--upstream-key-file", key, "--admin-password-file", admin,
			"--key-encryption-file", filepath.Join(dir, "synthetic-aead-key"), "--ready-file", ready)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "LANG=C.UTF-8",
			"TZ=UTC", "PYTHONPATH=" + filepath.Dir(legacy), "PYTHONDONTWRITEBYTECODE=1"}
		cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
		return cmd
	}
	health := func(port string) {
		t.Helper()
		client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}
		req, err := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:"+port+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatalf("local health returned %d", res.StatusCode)
		}
	}
	startPython := func() (*exec.Cmd, <-chan error) {
		t.Helper()
		if err := os.Remove(ready); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		cmd := pythonCmd()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		ended := make(chan error, 1)
		go func() { ended <- cmd.Wait(); close(ended) }()
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			if raw, err := os.ReadFile(ready); err == nil {
				port := strings.TrimSpace(string(raw))
				if n, err := strconv.Atoi(port); err == nil && n > 0 && n <= 65535 {
					health(port)
					return cmd, ended
				}
			}
			select {
			case err := <-ended:
				t.Fatalf("pinned Python exited before serving: %v", err)
			case <-ctx.Done():
				t.Fatal("pinned Python did not become ready")
			case <-tick.C:
			}
		}
	}
	stopPython := func(cmd *exec.Cmd, ended <-chan error) {
		t.Helper()
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-ended:
			// The pinned Python CLI has no SIGTERM handler. No requests
			// were in flight; the test waits for actual process exit.
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
				t.Fatalf("unexpected Python exit: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("pinned Python did not exit")
		}
	}

	if err := os.Symlink(dbPath, lockPath); err != nil {
		t.Fatal(err)
	}
	if out, err := goCmd().CombinedOutput(); err == nil || !strings.Contains(string(out), "unsafe synthetic SQLite writer path") {
		t.Fatalf("Go accepted a symlink at the legacy lock: %v %q", err, out)
	}
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}

	python, pythonEnded := startPython()
	lockBefore, err := os.Stat(lockPath)
	if err != nil || lockBefore.Mode().Perm() != 0o600 {
		t.Fatalf("pinned Python did not create the 0600 lock: %v", err)
	}
	if out, err := goCmd().CombinedOutput(); err == nil || !strings.Contains(string(out), "synthetic SQLite writer already active") ||
		strings.Contains(string(out), "READY") {
		t.Fatalf("Go started under the running Python gateway: %v %q", err, out)
	}
	if _, err := os.Stat(filepath.Join(dir, syntheticWriterLock)); !os.IsNotExist(err) {
		t.Fatalf("Go touched its later lock before the legacy lock: %v", err)
	}
	stopPython(python, pythonEnded)
	if err := os.Remove(ready); err != nil {
		t.Fatal(err)
	}

	g := goCmd()
	stdout, err := g.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Process.Kill() })
	goReady, goEnded := make(chan string, 1), make(chan error, 1)
	go func() {
		r := bufio.NewReader(stdout)
		line, _ := r.ReadString('\n')
		goReady <- strings.TrimSpace(line)
		_, _ = io.Copy(io.Discard, r)
		goEnded <- g.Wait()
		close(goEnded)
	}()
	select {
	case line := <-goReady:
		port, ok := strings.CutPrefix(line, "READY http://127.0.0.1:")
		if !ok || port == "" {
			t.Fatalf("Go did not boot after Python stopped: %q", line)
		}
		health(port)
	case <-ctx.Done():
		t.Fatal("Go readiness deadline")
	}
	blockedPython := pythonCmd()
	blockedPython.Stdout, blockedPython.Stderr = nil, nil
	if out, err := blockedPython.CombinedOutput(); err == nil || !strings.Contains(string(out), "another gateway owns this state") {
		t.Fatalf("pinned Python started under the running Go gateway: %v %q", err, out)
	}
	if _, err := os.Stat(ready); !os.IsNotExist(err) {
		t.Fatalf("blocked Python wrote readiness: %v", err)
	}
	if err := g.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-goEnded:
		if err != nil {
			t.Fatalf("Go graceful exit: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Go did not release its leases")
	}
	python, pythonEnded = startPython()
	stopPython(python, pythonEnded)

	lockAfter, err := os.Stat(lockPath)
	if err != nil || !os.SameFile(lockBefore, lockAfter) {
		t.Fatalf("legacy lock inode was replaced: %v", err)
	}
	dbAfter, err := os.Stat(dbPath)
	if err != nil || !os.SameFile(dbBefore, dbAfter) {
		t.Fatalf("database inode was replaced: %v", err)
	}
	l, err := openSynthetic(ctx, dir, defaultBusy, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	var rows, settled int
	err = l.db.QueryRowContext(ctx, "SELECT COUNT(*),SUM(CASE WHEN id='prior' AND status='settled' AND consumed=10 THEN 1 ELSE 0 END) FROM requests").
		Scan(&rows, &settled)
	if err != nil || rows != 1 || settled != 1 {
		t.Fatalf("boot/lease handoff changed ledger history: rows=%d settled=%d err=%v", rows, settled, err)
	}
}
