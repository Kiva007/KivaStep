//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const (
	installedCredentialDir = "credentials"
	installedProviderFile = "stepfun.key"
	installedAdminFile = "admin.password"
	installedCipherFile = "key-encryption.key"
)

var errInstalledCredentials = errors.New("invalid private installed gateway credentials")

func installedFixtureRoot(path string) bool {
	return filepath.Clean(path) == path && filepath.Dir(path) == "/tmp" &&
		strings.HasPrefix(filepath.Base(path), fixtureTempPrefix)
}

func validInstalledRehearsalRoster(ids []string) bool {
	if len(ids) > 64 { return false }
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if len(id) == 0 || len(id) > 64 { return false }
		for _, c := range id {
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '-' || c == '_') { return false }
		}
		if _, exists := seen[id]; exists { return false }
		seen[id] = struct{}{}
	}
	return true
}

func runInstalledFixture(ctx context.Context, cfg DeploymentConfig, ready func(net.Addr) error) error {
	if os.Geteuid() == 0 || ready == nil || cfg.Mode != "isolated-installed" || !cfg.valid() {
		return errors.New("installed rehearsal requires private isolated configuration and non-root")
	}
	root := cfg.Installed.StateRoot
	serve := func(l *ledger, input *releaseCredentials) error {
		provider, admin, key, err := loadInstalledFixture(root)
		if err != nil {
			return err
		}
		defer clear(key)
		if input != nil {
			providerAgain, err := input.loadProvider(ctx)
			if err != nil || provider != providerAgain || admin != input.adminPassword || !bytes.Equal(key, input.aead[:]) {
				return errInstalledCredentials
			}
			provider = providerAgain
		}
		mode := "isolated-installed"
		var members map[string]struct{}
		if cfg.Installed.RehearseIdentity {
			mode = "isolated-release-identity"
			members = make(map[string]struct{}, len(cfg.Installed.AudioMembers))
			for _, id := range cfg.Installed.AudioMembers { members[id] = struct{}{} }
		}
		if cfg.Installed.RehearseFixedOrigin {
			mode = "isolated-release-fixed-origin"
		}
		return runIsolatedLockedGateway(ctx, FixtureGatewayConfig{
			StateDir: root, Listen: cfg.Listen, Mock: cfg.Installed.MockTLS,
			EnableAudioChat: cfg.AudioChat, EnableRealtime: cfg.Realtime,
			ActivateDispatchSchema: true, Provisioned: true, ManualDisposal: cfg.ManualDisposal, runtimeMode: mode,
			rehearseIdentity: cfg.Installed.RehearseIdentity, audioMembers: members,
			rehearseFixedOrigin: cfg.Installed.RehearseFixedOrigin,
			rehearseScheduler: cfg.Installed.RehearseScheduler,
		}, l, provider, admin, key, ready)
	}
	if cfg.Installed.RehearseScheduler {
		// Real resource guards and SQLite identity verification, confined
		// by the installed rehearsal configuration and synthetic secret check.
		return withReleaseResources(ctx,root,filepath.Join(root,installedCredentialDir),installedAdminFile,serve)
	}
	return withFixtureGatewayWriter(ctx,root,defaultBusy,time.Now,func(l *ledger)error{return serve(l,nil)})
}

// The installation-shaped entry uses the same file encodings as pinned
// Python: trimmed text secrets and exactly 32 raw AEAD bytes, outside SQLite.
// It accepts only rehearsal material until live activation is separately
// implemented and approved. Path selection never falls back to environment
// variables, defaults, or canned credentials.
func loadInstalledFixture(root string) (provider, admin string, key []byte, err error) {
	real, e := filepath.EvalSymlinks(root)
	if e != nil || real != root {
		return "", "", nil, errInstalledCredentials
	}
	flags := syscall.O_RDONLY | syscall.O_DIRECTORY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC
	fd, e := syscall.Open(root, flags, 0)
	if e != nil {
		return "", "", nil, errInstalledCredentials
	}
	defer syscall.Close(fd)
	if !syntheticWriterMarked(fd) {
		return "", "", nil, errInstalledCredentials
	}
	cfd, e := syscall.Openat(fd, installedCredentialDir, flags, 0)
	if e != nil {
		return "", "", nil, errInstalledCredentials
	}
	dir := os.NewFile(uintptr(cfd), installedCredentialDir)
	defer dir.Close()
	info, e := dir.Stat()
	if e != nil || info.Mode().Perm() != 0o700 || !syntheticWriterOwned(info, false) {
		return "", "", nil, errInstalledCredentials
	}
	read := func(name string, limit int64) ([]byte, error) {
		f, st, e := syntheticWriterFile(cfd, name, syscall.O_RDONLY)
		if e != nil {
			return nil, errInstalledCredentials
		}
		defer f.Close()
		if (st.Mode().Perm() != 0o400 && st.Mode().Perm() != 0o600) ||
			st.Size() <= 0 || st.Size() > limit {
			return nil, errInstalledCredentials
		}
		value, e := io.ReadAll(io.LimitReader(f, limit+1))
		if e != nil || int64(len(value)) != st.Size() {
			clear(value)
			return nil, errInstalledCredentials
		}
		return value, nil
	}
	p, e := read(installedProviderFile, 256)
	if e != nil {
		return "", "", nil, e
	}
	defer clear(p)
	a, e := read(installedAdminFile, 256)
	if e != nil {
		return "", "", nil, e
	}
	defer clear(a)
	provider, admin = strings.TrimSpace(string(p)), strings.TrimSpace(string(a))
	if (provider != FixtureProviderKey && provider != rotatedFixtureProviderKey) || !fixtureAdminToken.MatchString(admin) {
		return "", "", nil, errInstalledCredentials
	}
	key, e = read(installedCipherFile, 32)
	if e != nil || !bytes.Equal(key, bytes.Repeat([]byte{1}, 32)) {
		clear(key)
		return "", "", nil, errInstalledCredentials
	}
	return provider, admin, key, nil
}
