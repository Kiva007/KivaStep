//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// These strings are not secrets. This executable uses a synthetic ledger
// and cannot substitute real provider or member keys.
const (
	FixtureProviderKey   = "synthetic-provider-fixture-not-a-secret"
	FixtureAdminPassword = "kivastep-assembly-fixture"
	fixtureTempPrefix    = "kivastep-stateproof-"
	fixtureCertificate   = "mock-ca.pem"
)

type FixtureGatewayConfig struct {
	StateDir        string // private directory named /tmp/kivastep-stateproof-*
	Listen          string // 127.0.0.1:0 is preferred
	Mock            string // literal 127.0.0.1:nonzero TLS mock; no URL or fallback
	EnableAudioChat bool   // opt-in; only synthetic member-a
	ManualDisposal  bool   // opt-in to guarded local admin evidence review
	EnableRealtime  bool   // opt-in; only synthetic fixture member/key
	ActivateDispatchSchema bool // opt-in additive migration on a marked fixture only
	runtimeMode     string // private entry-point health provenance
	rehearseIdentity bool
	rehearseFixedOrigin bool
	rehearseScheduler bool
	audioMembers map[string]struct{}
	Provisioned     bool   // require separate synthetic credential files
}

func fixturePort(address string, allowZero bool) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host != "127.0.0.1" || len(port) == 0 || len(port) > 5 {
		return false
	}
	for _, c := range port {
		if c < '0' || c > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(port)
	return err == nil && n <= 65535 && (n > 0 || allowZero)
}

func fixtureAdminPanel(l *ledger) (http.Handler, error) {
	key := bytes.Repeat([]byte{1}, 32)
	defer clear(key)
	return credentialedFixtureAdminPanel(l, FixtureAdminPassword, key)
}

func credentialedFixtureAdminPanel(l *ledger, admin string, key []byte) (*syntheticPanelActions, error) {
	p, err := newSyntheticPanel(l, sha256.Sum256([]byte("admin:"+admin)))
	if err != nil {
		return nil, err
	}
	proof, err := newAdminProof(l, key)
	if err != nil {
		return nil, err
	}
	return newSyntheticPanelActions(p, proof)
}

func fixtureRoots(dir string) (*x509.CertPool, error) {
	path := filepath.Join(dir, fixtureCertificate)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || !syntheticWriterOwned(info, true) ||
		info.Mode().Perm()&0o022 != 0 || info.Size() <= 0 || info.Size() > 64<<10 {
		return nil, errors.New("invalid fixture TLS certificate file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open fixture TLS certificate")
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, errors.New("fixture TLS certificate changed")
	}
	pem, err := io.ReadAll(io.LimitReader(f, 64<<10+1))
	roots := x509.NewCertPool()
	if err != nil || len(pem) > 64<<10 || !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("invalid fixture TLS certificate")
	}
	return roots, nil
}

func fixtureHostGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !rtLoopback(r.RemoteAddr) || !panelFixtureHost.MatchString(r.Host) ||
			r.URL.IsAbs() || len(r.Header.Values("X-Forwarded-Host")) != 0 {
			w.Header().Set("Connection", "close")
			if fixtureMemberInfoPath(r.URL.EscapedPath()) {
				fixtureMemberInfoError(w, 403, "local_host_required")
				return
			}
			http.Error(w, "loopback only", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Fixture-specific member tokens never enter the common lifecycle.
func fixtureMemberGuard(router http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/step_plan/v1/chat/completions", "/v1/chat/completions", "/step_plan/v1/messages", "/v1/messages",
			tts.StepPlanPath, tts.Route, asr.StepPlanPath, asr.Route:
			bearer := r.Header.Get("Authorization")
			token, hasBearer := strings.CutPrefix(bearer, "Bearer ")
			x := r.Header.Get("X-Api-Key")
			// The fixture refuses even well-formed, non-fixture member keys.
			if (bearer != "" && (!hasBearer || !allowedFixtureKey(token))) ||
				(x != "" && !allowedFixtureKey(x)) ||
				(bearer == "" && x == "") {
				w.Header().Set("Connection", "close")
				panelReadError(w, 401, "invalid_member_key")
				return
			}
		}
		router.ServeHTTP(w, r)
	})
}

// RunFixtureGateway serves a real HTTP listener but deliberately cannot use
// a production database, provider address, provider credential or public bind.
func RunFixtureGateway(ctx context.Context, cfg FixtureGatewayConfig, ready func(net.Addr) error) error {
	if os.Geteuid() == 0 || ready == nil || !fixturePort(cfg.Listen, true) || !fixturePort(cfg.Mock, false) ||
		filepath.Dir(cfg.StateDir) != "/tmp" || !strings.HasPrefix(filepath.Base(cfg.StateDir), fixtureTempPrefix) ||
		filepath.Clean(cfg.StateDir) != cfg.StateDir {
		return errors.New("requires non-root, loopback and private /tmp/kivastep-stateproof-* fixture directory")
	}
	provider, admin := FixtureProviderKey, FixtureAdminPassword
	key := bytes.Repeat([]byte{1}, 32)
	defer func() { clear(key) }()
	if cfg.Provisioned {
		var err error
		provider, admin, key, err = loadProvisionedFixture(cfg.StateDir)
		if err != nil {
			return err
		}
	}
	return withFixtureGatewayWriter(ctx, cfg.StateDir, defaultBusy, time.Now, func(l *ledger) error {
		return runIsolatedLockedGateway(ctx, cfg, l, provider, admin, key, ready)
	})
}

// Calls the runtime assembler only after the respective entry point has
// validated its isolated configuration and acquired the two writer leases.
func runIsolatedLockedGateway(ctx context.Context, cfg FixtureGatewayConfig, l *ledger, provider, admin string, key []byte, ready func(net.Addr) error) error {
	roots, err := fixtureRoots(cfg.StateDir)
	if err != nil {
		return err
	}
	var clients gatewayProviderClients
	if cfg.rehearseFixedOrigin {
		if !cfg.rehearseIdentity || fixtureFixedOriginSafe(ctx,cfg.StateDir) != nil {
			return errFixedOriginRehearsal
		}
		clients, err = newFixedProviderClients(provider)
	} else {
		clients, err = newFixtureProviderClients(cfg.Mock, provider, roots, cfg.EnableRealtime)
	}
	if err != nil {
		return err
	}
	admission := &probeRouteAdmission{state: l, client: clients.probe, mockKey: provider, durableDispatch: true}
	// ASR/TTS share the durable dispatch lifecycle. Their transport is fixture-only.
	audio := audioAdmission{state: l}
	mode := cfg.runtimeMode
	if mode == "" {
		mode = "synthetic-go-fixture"
	}
	deps := gatewayRuntimeDependencies{
		mode: mode, transport: clients.chat, textAdmission: admission,
		asrClient: clients.asr, asrAdmission: audio,
		ttsClient: clients.tts, ttsAdmission: audio,
		loadTTSKey: func(context.Context) string { return provider },
	}
	members := map[string]struct{}{"member-a": {}}
	rtIngress, rtToken := realtimeFixtureIngress, allowedFixtureKey
	if cfg.rehearseIdentity {
		identity, err := newReleaseIdentityPolicies(l, releaseIdentityConfig{PublicHost: releasePolicyHost, AdminPassword: admin, AEAD: key})
		if err != nil { return err }
		deps.panel, deps.memberInfo = identity.panel, identity.memberInfo
		deps.hostPolicy, deps.memberPolicy = identity.hostPolicy, identity.memberPolicy
		members = cfg.audioMembers
		rtIngress = func(r *http.Request) bool { return r.Host == releasePolicyHost && localProxyPeer(r.RemoteAddr) }
		rtToken = func(token string) bool { return strings.HasPrefix(token, "ksm_") }
	} else {
		panel, err := credentialedFixtureAdminPanel(l, admin, key)
		if err != nil { return err }
		deps.panel, deps.memberInfo = panel, http.HandlerFunc(l.fixtureMemberInfo)
		deps.hostPolicy, deps.memberPolicy = fixtureHostGuard, fixtureMemberGuard
		if cfg.Provisioned && cfg.ManualDisposal { deps.manual = http.HandlerFunc(panel.manualDisposal) }
	}
	if cfg.EnableAudioChat {
		deps.audioChatAdmission = fixtureAudioChatAdmission{admission}
		deps.audioChatMembers = members
	}
	if cfg.EnableRealtime {
		deps.realtime = func(slots *chat.Slots) (http.Handler, error) {
			return newGatewayRealtimeRoute(l, slots, clients.realtime, provider,
				rtIngress, rtToken, members), nil
		}
	}
	router, err := assembleGatewayRuntime(deps)
	if err != nil {
		return err
	}
	var scheduler *privateDispositionService
	defer func() {
		if scheduler != nil { scheduler.Close() }
	}()
	return serveGatewayListener(ctx, cfg.Listen, router, func() error {
		if cfg.ActivateDispatchSchema {
			if err := l.activateDispatchSchema(ctx); err != nil {
				return fmt.Errorf("dispatch schema activation: %w", err)
			}
		}
		if err := l.recoverSynthetic(ctx); err != nil {
			return fmt.Errorf("fixture recovery: %w", err)
		}
		if cfg.rehearseScheduler {
			if err := l.activateScheduledJobs(ctx); err != nil { return err }
			scheduler, err = startScheduledDisposition(ctx,l,privateDispositionConfig{
				directory:filepath.Join(cfg.StateDir,"scheduled-operator"),operatorUID:uint32(os.Geteuid()),
			},true)
			if err != nil { return err }
		}
		return nil
	}, ready)
}
