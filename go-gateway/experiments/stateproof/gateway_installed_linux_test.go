//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeInstalledTestCredentials(t *testing.T, root, provider, admin string) {
	t.Helper()
	dir := filepath.Join(root, installedCredentialDir)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		installedProviderFile: []byte(provider + "\n"),
		installedAdminFile: []byte(admin + "\n"),
		installedCipherFile: bytes.Repeat([]byte{1}, 32),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func testInstalledCredentialStartupRefusals(t *testing.T, ctx context.Context, exe string) {
	root, err := os.MkdirTemp("/tmp", fixtureTempPrefix)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	oracle(t, "seed", root)
	l, err := openSynthetic(ctx, root, defaultBusy, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	refused := func() {
		t.Helper()
		// No mock is listening and no certificate is installed: reaching
		// either of those prerequisites is itself a credential gate failure.
		cmd := gatewayTestCommand(t, ctx, exe, true, "-installed", "-state-dir", root, "-mock", "127.0.0.1:1")
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), errInstalledCredentials.Error()) || strings.Contains(string(out), "READY") {
			t.Fatalf("invalid installed credentials were not rejected before readiness: %v %q", err, out)
		}
		var table bool
		if err := l.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='go_dispatch')").Scan(&table); err != nil || table {
			t.Fatalf("invalid credentials allowed schema activation: table=%v err=%v", table, err)
		}
	}
	refused()
	writeInstalledTestCredentials(t, root, FixtureProviderKey, "fixture-admin-InstallOperator42")
	dir := filepath.Join(root, installedCredentialDir)
	key := filepath.Join(dir, installedCipherFile)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(os.Chmod(dir, 0o750))
	refused()
	check(os.Chmod(dir, 0o700))
	check(os.Chmod(key, 0o644))
	refused()
	check(os.Chmod(key, 0o600))
	named := key+".original"
	check(os.Rename(key, named))
	check(os.Symlink(named, key))
	refused()
	check(os.Remove(key))
	check(os.Link(named, key))
	refused()
	check(os.Remove(key))
	check(os.WriteFile(key, bytes.Repeat([]byte{1}, 31), 0o600))
	refused()
	check(os.WriteFile(key, bytes.Repeat([]byte{4}, 32), 0o600))
	refused()
}


func testInstalledFixedProviderFactory(t *testing.T, ctx context.Context, exe string) {
	root, err := os.MkdirTemp("/tmp", fixtureTempPrefix)
	if err != nil { t.Fatal(err) }
	defer os.RemoveAll(root)
	oracle(t, "seed", root)
	db := filepath.Join(root, "state.sqlite")
	old, err := os.ReadFile(db)
	if err != nil { t.Fatal(err) }
	writeInstalledTestCredentials(t, root, rotatedFixtureProviderKey, "fixture-admin-ProviderOperator42")
	// No fixture CA file or listening origin exists. The actual CLI can
	// construct fixed clients but cannot enter readiness or touch SQLite.
	cmd := gatewayTestCommand(t, ctx, exe, true, "-installed", "-state-dir", root, "-mock", "127.0.0.1:1")
	cmd.Args = append(cmd.Args, "-check-fixed-provider-factory")
	result, err := cmd.CombinedOutput()
	want := "FIXED_PROVIDER_FACTORY_OK chat messages quota asr tts realtime no-network\n"
	if err != nil || string(result) != want {
		t.Fatalf("offline fixed provider preflight did not complete: %v %q",err,result)
	}
	if next, err := os.ReadFile(db); err != nil || !bytes.Equal(old,next) {
		t.Fatal("offline fixed provider preflight changed SQLite")
	}
	// Removing the file is not permitted to fall back to an environment
	// credential or built-in default.
	if err := os.Remove(filepath.Join(root, installedCredentialDir, installedProviderFile)); err != nil { t.Fatal(err) }
	bad := gatewayTestCommand(t, ctx, exe, true, "-installed", "-state-dir", root, "-mock", "127.0.0.1:1")
	bad.Args = append(bad.Args, "-check-fixed-provider-factory")
	if out, err := bad.CombinedOutput(); err == nil || !strings.Contains(string(out), errInstalledCredentials.Error()) {
		t.Fatalf("fixed client preflight accepted missing credentials: %v %q",err,out)
	}
}
