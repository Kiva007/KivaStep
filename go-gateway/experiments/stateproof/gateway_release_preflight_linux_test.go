//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func testReleaseProfilePreflight(t *testing.T, ctx context.Context, exe string) {
	root, err := os.MkdirTemp("/tmp", "kivastep-release-preflight-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	configPath := filepath.Join(root, "release.json")
	cfg := DeploymentConfig{Mode:"release", Listen:releaseListen, Release:&releaseProfile{
		EnableProduction:true, StateDir:releaseStateDir, CredentialsDir:releaseCredentialDir,
		PublicHost:releasePublicHost, AdminFile:filepath.Join(releaseCredentialDir, "admin.password"),
	}}
	write := func(c DeploymentConfig) {
		t.Helper()
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(configPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	bad := func(issue string, args ...string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, exe, append([]string{"-config", configPath}, args...)...).CombinedOutput()
		if err == nil || !strings.Contains(string(out), issue) || strings.Contains(string(out), "READY ") {
			t.Fatalf("release refusal %q: %q (%v)", issue, out, err)
		}
	}
	badPaths := []func(*DeploymentConfig){
		func(c *DeploymentConfig) { c.Release.EnableProduction = false },
		func(c *DeploymentConfig) { c.Listen = "0.0.0.0:8775" },
		func(c *DeploymentConfig) { c.Release.PublicHost = "api.kivaspace.com.evil.invalid" },
		func(c *DeploymentConfig) { c.Release.StateDir = "/tmp/pretend-release" },
		func(c *DeploymentConfig) { c.Release.AdminFile = "/etc/kivastep-prod/../admin.password" },
		func(c *DeploymentConfig) { c.Release.AdminFile = "/etc/kivastep-prod/stepfun.key" },
		func(c *DeploymentConfig) { c.Mock = "127.0.0.1:443" },
	}
	for _, change := range badPaths {
		broken := cfg
		profile := *cfg.Release
		broken.Release = &profile
		change(&broken)
		write(broken)
		bad("invalid gateway configuration")
	}
	write(cfg)
	bad("production activation requires a separately installed root authority marker")
	bad(errReleaseSnapshot.Error(), "-preflight-snapshot", "/var/lib/kivastep-prod/state.sqlite")

	l, dir := fixture(t)
	source := filepath.Join(dir, "state.sqlite")
	snapshot := filepath.Join(root, "state.snapshot.sqlite")
	copySnapshot := func() []byte {
		t.Helper()
		for _, suffix := range []string{"-journal", "-wal", "-shm"} {
			if _, err := os.Lstat(source+suffix); !os.IsNotExist(err) {
				t.Fatalf("snapshot source not offline: %s: %v", suffix, err)
			}
		}
		if err := os.Remove(snapshot); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		image, err := os.ReadFile(source)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(snapshot, image, 0o400); err != nil {
			t.Fatal(err)
		}
		return image
	}
	check := func(wantInflight, wantIntent bool) {
		t.Helper()
		image := copySnapshot()
		out, err := exec.CommandContext(ctx, exe, "-config", configPath, "-preflight-snapshot", snapshot).CombinedOutput()
		var report ReleasePreflightReport
		if err != nil || json.Unmarshal(out, &report) != nil ||
			report.Serving || !report.LegacySchema ||
			report.StepPlanHTTPS != releaseUpstream || report.StepPlanRealtime != releaseRealtime ||
			report.Inflight != wantInflight || report.UnresolvedSend != wantIntent || len(report.Unmet) != 2 {
			t.Fatalf("preflight result %q (%v)", out, err)
		}
		after, err := os.ReadFile(snapshot)
		if err != nil || !bytes.Equal(image, after) {
			t.Fatal("offline preflight changed snapshot bytes")
		}
		for _, suffix := range []string{"-journal", "-wal", "-shm", ".lock"} {
			if _, err := os.Lstat(snapshot+suffix); !os.IsNotExist(err) {
				t.Fatalf("preflight wrote a sidecar: %s", suffix)
			}
		}
	}
	check(false, false)
	seedTrackedDispatch(t, l, dispatchProofArmed)
	if _, err := l.armDispatch(ctx, dispatchProofArmed); err != nil {
		t.Fatal(err)
	}
	check(true, true)
	if err := os.WriteFile(snapshot+"-wal", []byte("not a completed snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	bad(errReleaseSnapshot.Error(), "-preflight-snapshot", snapshot)
	if err := os.Remove(snapshot+"-wal"); err != nil {
		t.Fatal(err)
	}
	migrate, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer migrate.Rollback()
	if _, err := migrate.ExecContext(ctx, "ALTER TABLE members DROP COLUMN password_hash"); err != nil {
		t.Fatal(err)
	}
	if err := migrate.Commit(); err != nil {
		t.Fatal(err)
	}
	copySnapshot()
	bad(errReleaseSnapshot.Error(), "-preflight-snapshot", snapshot)
}
