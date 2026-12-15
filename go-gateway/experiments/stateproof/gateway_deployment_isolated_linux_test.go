//go:build linux

package stateproof

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// All gates below start the very same isolated deployment executable.
// The older fixture entry continues to exercise equivalent gates separately.
func TestDeploymentIsolatedExecutable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("gateway executable refuses root")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	exe := os.Getenv("KIVASTEP_INTEGRATED_BINARY")
	if exe == "" {
		exe = filepath.Join(t.TempDir(), "kivastep-gateway")
		if out, err := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", exe, "./cmd/kivastep-gateway").CombinedOutput(); err != nil {
			t.Fatalf("build isolated deployment executable: %v\n%s", err, out)
		}
	} else if !filepath.IsAbs(exe) || filepath.Base(exe) != "kivastep-gateway" {
		t.Fatal("invalid integrated gateway binary path")
	}
	artifact, err := os.ReadFile(exe)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("isolated deployment executable SHA-256=%x", sha256.Sum256(artifact))
	t.Run("core_HTTP_and_billing", func(t *testing.T) { testGatewayExecutable(t, exe, true) })
	t.Run("provisioned_credentials_and_billing", func(t *testing.T) { testGatewayExecutable(t, exe, true, true) })
	t.Run("go_manual_disposition", func(t *testing.T) { testGatewayManualDisposal(t, ctx, exe) })
	t.Run("installed_manual_disposition", func(t *testing.T) { testGatewayManualDisposal(t, ctx, exe, true) })
	t.Run("installed_credentials_rejected_before_activation", func(t *testing.T) { testInstalledCredentialStartupRefusals(t, ctx, exe) })
	t.Run("release_profile_offline_only", func(t *testing.T) { testReleaseProfilePreflight(t, ctx, exe) })
	t.Run("release_resource_factory", testReleaseResourceFactory)
	t.Run("private_unix_manual_disposition", testPrivateUnixDisposition)
	t.Run("audio_chat_and_realtime", func(t *testing.T) { testGatewayAudioChatRealtimeDrain(t, exe, true) })
	t.Run("installed_realtime_ledger_auth", func(t *testing.T) { testGatewayAudioChatRealtimeDrain(t, exe, true, true) })
	t.Run("offline_fixed_provider_factory", func(t *testing.T) { testInstalledFixedProviderFactory(t, ctx, exe) })
	t.Run("installed_release_config_rejects_mixed_inputs", TestDeploymentIsolatedConfigRefusesMixedInputs)
	t.Run("pinned_Python_same_inode_writer_fencing", func(t *testing.T) { testGatewayFencesPinnedPython(t, exe, true) })
	t.Run("dispatch_activation_rejects_inflight_or_incompatible", testDispatchActivationGuards)
	t.Run("runtime_dependency_injection", testGatewayRuntimeDependencyInjection)
}

func useGatewayTestBinary(t *testing.T, ctx context.Context, exe string) string {
	t.Helper()
	if exe != "" {
		return exe
	}
	exe = filepath.Join(t.TempDir(), "kivastep-go-fixture")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", exe, "./cmd/kivastep-go-fixture").CombinedOutput(); err != nil {
		t.Fatalf("build fixture executable: %v\n%s", err, out)
	}
	return exe
}

func gatewayTestCommand(t *testing.T, ctx context.Context, exe string, deployment bool, args ...string) *exec.Cmd {
	t.Helper()
	if !deployment {
		return exec.CommandContext(ctx, exe, args...)
	}
	cfg := DeploymentConfig{Mode: "isolated-fixture"}
	f := flag.NewFlagSet("gatewayFixture", flag.ContinueOnError)
	f.StringVar(&cfg.StateDir, "state-dir", "", "")
	f.StringVar(&cfg.Mock, "mock", "", "")
	f.StringVar(&cfg.Listen, "listen", "127.0.0.1:0", "")
	var provisioned, installed bool
	f.BoolVar(&provisioned, "provisioned", false, "")
	f.BoolVar(&installed, "installed", false, "")
	f.BoolVar(&cfg.AudioChat, "audio-chat", false, "")
	f.BoolVar(&cfg.ManualDisposal, "manual-disposition", false, "")
	f.BoolVar(&cfg.ActivateDispatchSchema, "activate-dispatch-schema", false, "")
	f.BoolVar(&cfg.Realtime, "realtime", false, "")
	if err := f.Parse(args); err != nil || f.NArg() != 0 {
		t.Fatalf("invalid test arguments: %v", err)
	}
	if provisioned {
		cfg.Mode = "isolated-provisioned"
	}
	if installed {
		cfg.Mode = "isolated-installed"
		cfg.Installed = &isolatedInstalledConfig{StateRoot: cfg.StateDir, MockTLS: cfg.Mock}
		cfg.StateDir, cfg.Mock = "", ""
	}
	payload, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "gateway.json")
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	return exec.CommandContext(ctx, exe, "-config", path)
}

func TestDeploymentIsolatedConfigRefusesMixedInputs(t *testing.T) {
	for _, input := range []string{
		`{"mode":"isolated-installed","listen":"127.0.0.1:0","isolated_manual_disposition":true,"isolated_installed":{"state_root":"/tmp/kivastep-stateproof-a","mock_tls":"127.0.0.1:443","rehearse_release_identity":true}}`,
		`{"mode":"isolated-installed","listen":"127.0.0.1:0","isolated_realtime":true,"isolated_installed":{"state_root":"/tmp/kivastep-stateproof-a","mock_tls":"127.0.0.1:443","rehearse_release_identity":true}}`,
		`{"mode":"isolated-installed","listen":"127.0.0.1:0","isolated_realtime":true,"isolated_installed":{"state_root":"/tmp/kivastep-stateproof-a","mock_tls":"127.0.0.1:443","rehearse_release_identity":true,"audio_member_ids":["dup","dup"]}}`,
		`{"mode":"isolated-fixture","listen":"127.0.0.1:0","isolated_state_dir":"/tmp/test","isolated_tls_mock":"127.0.0.1:443","sqlite_snapshot":"/tmp/state.snapshot.sqlite"}`,
		`{"mode":"standby","listen":"127.0.0.1:0","sqlite_snapshot":"/tmp/state.snapshot.sqlite","isolated_audio_chat":true}`,
		`{"mode":"isolated-fixture","listen":"127.0.0.1:0","isolated_state_dir":"/tmp/test","isolated_tls_mock":"203.0.113.1:443"}`,
		`{"mode":"isolated-fixture","listen":"127.0.0.1:0","isolated_state_dir":"/tmp/test","isolated_tls_mock":"127.0.0.1:443","isolated_manual_disposition":true}`,
		`{"mode":"serve","listen":"127.0.0.1:0"}`,
		`{"mode":"isolated-installed","listen":"127.0.0.1:0","isolated_installed":{"state_root":"/var/lib/kivastep","mock_tls":"127.0.0.1:443"}}`,
		`{"mode":"isolated-installed","listen":"127.0.0.1:0","isolated_installed":{"state_root":"/tmp/kivastep-stateproof-a","mock_tls":"api.stepfun.com:443"}}`,
		`{"mode":"isolated-installed","listen":"127.0.0.1:0","isolated_activate_dispatch_schema":true,"isolated_installed":{"state_root":"/tmp/kivastep-stateproof-a","mock_tls":"127.0.0.1:443"}}`,
		`{"mode":"standby","listen":"127.0.0.1:0","sqlite_snapshot":"/tmp/state.snapshot.sqlite","isolated_installed":{"state_root":"/tmp/kivastep-stateproof-a","mock_tls":"127.0.0.1:443"}}`,
	} {
		if _, err := ParseDeploymentConfig(strings.NewReader(input)); err == nil {
			t.Fatal("accepted an unsafe config")
		}
	}
}
