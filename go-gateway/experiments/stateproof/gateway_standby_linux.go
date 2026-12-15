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

type DeploymentConfig struct {
	Mode     string `json:"mode"`
	Listen   string `json:"listen"`
	Snapshot string `json:"sqlite_snapshot"`
}

func ParseDeploymentConfig(r io.Reader) (DeploymentConfig, error) {
	const cap = 8 << 10
	var cfg DeploymentConfig
	l := &io.LimitedReader{R: r, N: cap+1}
	d := json.NewDecoder(l)
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF || l.N <= 0 || !cfg.valid() {
		return DeploymentConfig{}, errors.New("invalid standby configuration")
	}
	return cfg, nil
}

func (c DeploymentConfig) valid() bool {
	return c.Mode == "standby" && fixturePort(c.Listen, true) &&
		filepath.IsAbs(c.Snapshot) && filepath.Clean(c.Snapshot) == c.Snapshot &&
		filepath.Base(c.Snapshot) == "state.snapshot.sqlite"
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
	if os.Geteuid() == 0 || !cfg.valid() || ready == nil {
		return errors.New("standby requires a valid configuration and a non-root process")
	}
	if err := verifyDeploymentSnapshot(ctx, cfg.Snapshot); err != nil {
		return err
	}
	return serveGatewayListener(ctx, cfg.Listen, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "{\"status\":\"standby\",\"traffic_ready\":false}\n")
	}), nil, ready)
}
