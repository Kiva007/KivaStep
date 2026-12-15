//go:build linux

package stateproof

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDeploymentStandbyExecutable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("gateway standby refuses root")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	exe := filepath.Join(dir, "kivastep-gateway")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", exe, "./cmd/kivastep-gateway").CombinedOutput(); err != nil {
		t.Fatalf("build actual entry: %v\n%s", err, out)
	}
	source := t.TempDir()
	oracle(t, "seed", source)
	for _, suffix := range []string{"-journal", "-wal", "-shm"} {
		if _, err := os.Lstat(filepath.Join(source, "state.sqlite"+suffix)); !os.IsNotExist(err) {
			t.Fatalf("closed source has sidecar %s: %v", suffix, err)
		}
	}
	original, err := os.ReadFile(filepath.Join(source, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot := filepath.Join(dir, "state.snapshot.sqlite")
	if err = os.WriteFile(snapshot, original, 0o400); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "standby.json")
	writeConfig := func(mode, listen, path string) {
		t.Helper()
		raw, err := json.Marshal(DeploymentConfig{Mode: mode, Listen: listen, Snapshot: path})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	reject := func() {
		t.Helper()
		if out, err := exec.CommandContext(ctx, exe, "-config", cfgPath).CombinedOutput(); err == nil || bytes.Contains(out, []byte("STANDBY ")) {
			t.Fatalf("unsafe config started: %v %s", err, out)
		}
	}
	writeConfig("serve", "127.0.0.1:0", snapshot)
	reject()
	writeConfig("standby", "0.0.0.0:0", snapshot)
	reject()
	writeConfig("standby", "127.0.0.1:0", snapshot)
	if err := os.WriteFile(snapshot+"-wal", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	reject()
	if err := os.Remove(snapshot+"-wal"); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-config", cfgPath)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := false
	defer func() {
		if !done {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	base, ok := strings.CutPrefix(strings.TrimSpace(line), "STANDBY ")
	if err != nil || !ok {
		t.Fatalf("standby registration: %q (%v)", line, err)
	}
	client := &http.Client{Transport: &http.Transport{}, Timeout: 3*time.Second}
	defer client.CloseIdleConnections()
	for _, route := range []string{"/healthz", "/step_plan/v1/chat/completions", "/admin"} {
		req, err := http.NewRequestWithContext(ctx, "GET", base+route, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || response.StatusCode != 503 || !bytes.Contains(body, []byte("\"traffic_ready\":false")) {
			t.Fatalf("%s: %d %s %v", route, response.StatusCode, body, err)
		}
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	done = true
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(snapshot)
	if err != nil || !bytes.Equal(original, after) {
		t.Fatal("snapshot changed")
	}
	for _, suffix := range []string{"-journal", "-wal", "-shm", ".lock"} {
		if _, err := os.Lstat(snapshot+suffix); !os.IsNotExist(err) {
			t.Fatalf("standby wrote a sidecar: %s", suffix)
		}
	}
}
