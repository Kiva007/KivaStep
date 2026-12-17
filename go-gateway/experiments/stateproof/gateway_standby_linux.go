//go:build linux

package stateproof

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
)

type isolatedInstalledConfig struct {
	StateRoot string `json:"state_root"`
	MockTLS   string `json:"mock_tls"`
	RehearseScheduler bool `json:"rehearse_scheduler,omitempty"`
	RehearseFixedOrigin bool `json:"rehearse_fixed_origin,omitempty"`
	RehearseIdentity bool `json:"rehearse_release_identity,omitempty"`
	AudioMembers []string `json:"audio_member_ids,omitempty"`
}

type DeploymentConfig struct {
	Release   *releaseProfile `json:"release,omitempty"`
	Installed *isolatedInstalledConfig `json:"isolated_installed,omitempty"`
	Mode      string `json:"mode"`
	Listen    string `json:"listen"`
	Snapshot  string `json:"sqlite_snapshot,omitempty"`
	StateDir  string `json:"isolated_state_dir,omitempty"`
	Mock      string `json:"isolated_tls_mock,omitempty"`
	AudioChat bool   `json:"isolated_audio_chat,omitempty"`
	ActivateDispatchSchema bool `json:"isolated_activate_dispatch_schema,omitempty"`
	ManualDisposal bool `json:"isolated_manual_disposition,omitempty"`
	Realtime  bool   `json:"isolated_realtime,omitempty"`
}

func ParseDeploymentConfig(r io.Reader) (DeploymentConfig, error) {
	const cap = 8 << 10
	var cfg DeploymentConfig
	l := &io.LimitedReader{R: r, N: cap+1}
	d := json.NewDecoder(l)
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF || l.N <= 0 || !cfg.valid() {
		return DeploymentConfig{}, errors.New("invalid gateway configuration")
	}
	return cfg, nil
}

func (c DeploymentConfig) valid() bool {
	if c.Mode == "release" {
		return c.Release.valid() && c.Listen == releaseListen &&
			c.Installed == nil && c.Snapshot == "" && c.StateDir == "" && c.Mock == "" &&
			!c.AudioChat && !c.Realtime && !c.ManualDisposal && !c.ActivateDispatchSchema
	}
	if c.Release != nil || !fixturePort(c.Listen, true) {
		return false
	}
	switch c.Mode {
	case "standby":
		return c.Installed == nil && c.StateDir == "" && c.Mock == "" && !c.AudioChat && !c.Realtime && !c.ManualDisposal && !c.ActivateDispatchSchema &&
			filepath.IsAbs(c.Snapshot) && filepath.Clean(c.Snapshot) == c.Snapshot &&
			filepath.Base(c.Snapshot) == "state.snapshot.sqlite"
	case "isolated-fixture", "isolated-provisioned":
		return c.Installed == nil && c.Snapshot == "" && c.StateDir != "" && fixturePort(c.Mock, false) &&
			(!c.ManualDisposal || c.Mode == "isolated-provisioned")
	case "isolated-installed":
		if c.Snapshot != "" || c.StateDir != "" || c.Mock != "" || c.ActivateDispatchSchema ||
			c.Installed == nil || !fixturePort(c.Installed.MockTLS, false) || !installedFixtureRoot(c.Installed.StateRoot) {
			return false
		}
		if !c.Installed.RehearseIdentity {
			return !c.Installed.RehearseScheduler && !c.Installed.RehearseFixedOrigin && len(c.Installed.AudioMembers) == 0
		}
		// Public-profile routing never mounts private manual review.
		return !c.ManualDisposal && (!c.Installed.RehearseScheduler || c.Installed.RehearseFixedOrigin) &&
			(!c.Installed.RehearseFixedOrigin || c.Installed.MockTLS == "127.0.0.1:443") &&
			(c.AudioChat || c.Realtime) == (len(c.Installed.AudioMembers) > 0) &&
			validInstalledRehearsalRoster(c.Installed.AudioMembers)
	default:
		return false
	}
}

// RunDeploymentGateway selects an offline standby listener or the guarded
// isolated router, or separately authorized and fenced release entry.
func RunDeploymentGateway(ctx context.Context, cfg DeploymentConfig, ready func(net.Addr) error) error {
	if !cfg.valid() {
		return errors.New("invalid gateway configuration")
	}
	if cfg.Mode == "release" {
		return runReleaseGateway(ctx,cfg,ready)
	}
	if cfg.Mode == "standby" {
		return RunDeploymentStandby(ctx, cfg, ready)
	}
	if cfg.Mode == "isolated-installed" {
		return runInstalledFixture(ctx, cfg, ready)
	}
	return RunFixtureGateway(ctx, FixtureGatewayConfig{
		StateDir: cfg.StateDir, Listen: cfg.Listen, Mock: cfg.Mock,
		EnableAudioChat: cfg.AudioChat, EnableRealtime: cfg.Realtime, ManualDisposal: cfg.ManualDisposal, ActivateDispatchSchema: cfg.ActivateDispatchSchema, Provisioned: cfg.Mode == "isolated-provisioned",
	}, ready)
}

func verifyDeploymentSnapshot(ctx context.Context, path string) error {
	const invalid = "standby requires an offline private SQLite snapshot with a compatible core schema"
	dir := filepath.Dir(path)
	real, err := filepath.EvalSymlinks(path)
	if err != nil || real != path {
		return errors.New(invalid)
	}
	d, err := os.Lstat(dir)
	if err != nil || !d.IsDir() || d.Mode().Perm() != 0o700 ||
		d.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New(invalid)
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o400 ||
		info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) ||
		info.Sys().(*syscall.Stat_t).Nlink != 1 {
		return errors.New(invalid)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); !os.IsNotExist(err) {
			return errors.New(invalid)
		}
	}

	// The input is a separate completed snapshot, never the live DB.
	// immutable prevents even SQLite sidecars and locks, and would be
	// incorrect for a concurrently written database.
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&immutable=1"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return errors.New(invalid)
	}
	defer db.Close()
	for _, q := range []string{
		"SELECT id, enabled, deleted, budget, concurrency_limit FROM members LIMIT 0",
		"SELECT id, member_id, key_hash, enabled, key_budget, key_used_carry, key_used_carry_period FROM member_keys LIMIT 0",
		"SELECT id, member_id, key_id, period, status, reserved, consumed, settle_reason FROM requests LIMIT 0",
		"SELECT request_id FROM request_cache LIMIT 0",
	} {
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return errors.New(invalid)
		}
		rows.Close()
	}
	return nil
}

// RunDeploymentStandby shares the tested listener/drain lifecycle but installs
// no mutation-capable dependencies. It cannot accept provider credentials,
// take a writer lease, change schema, or forward requests.
func RunDeploymentStandby(ctx context.Context, cfg DeploymentConfig, ready func(net.Addr) error) error {
	if os.Geteuid() == 0 || cfg.Mode != "standby" || !cfg.valid() || ready == nil {
		return errors.New("standby requires a valid configuration and a non-root process")
	}
	if err := verifyDeploymentSnapshot(ctx, cfg.Snapshot); err != nil {
		return err
	}
	return serveGatewayListener(ctx, cfg.Listen, fixtureHostGuard(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "{\"status\":\"standby\",\"traffic_ready\":false}\n")
	})), nil, ready)
}
