//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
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
	"sync"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/audiochat"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
	"github.com/Kiva007/KivaStep/go-gateway/messages"
	"github.com/Kiva007/KivaStep/go-gateway/probe"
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

type fixtureIngress struct {
	mu     sync.Mutex
	closed bool
	active sync.WaitGroup
	router http.Handler
}

func (g *fixtureIngress) stop() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

func (g *fixtureIngress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		w.Header().Set("Connection", "close")
		http.Error(w, "draining", http.StatusServiceUnavailable)
		return
	}
	g.active.Add(1)
	g.mu.Unlock()
	defer g.active.Done()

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
	g.router.ServeHTTP(w, r)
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

func fixturePath(h http.Handler, local string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		copy := r.Clone(r.Context())
		copy.URL.Path, copy.URL.RawPath = local, ""
		h.ServeHTTP(w, copy)
	}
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
		roots, err := fixtureRoots(cfg.StateDir)
		if err != nil {
			return err
		}
		t, err := chat.NewLocalTransport(chat.LocalTransportConfig{
			Authority: cfg.Mock, MockKey: provider,
			TLS:        &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
			FirstEvent: 100 * time.Second, Idle: 15 * time.Second, Connect: 5 * time.Second,
		})
		if err != nil {
			return err
		}
		p, err := probe.NewLoopbackClient(cfg.Mock, roots)
		if err != nil {
			return err
		}
		recognition, err := asr.NewLoopbackClient(cfg.Mock, provider, roots)
		if err != nil {
			return err
		}
		speech, err := tts.NewLocalClient("https://"+cfg.Mock, roots)
		if err != nil {
			return err
		}
		panel, err := credentialedFixtureAdminPanel(l, admin, key)
		if err != nil {
			return err
		}
		slots := &chat.Slots{}
		admission := &probeRouteAdmission{state: l, client: p, mockKey: provider, durableDispatch: true}
		completion := &chat.Handler{Transport: t, Ledger: admission, Slots: slots, EnableNonstream: true}
		if cfg.EnableAudioChat {
			talk := &audiochat.Handler{
				Enabled: true, Members: map[string]struct{}{"member-a": {}},
				Ledger: fixtureAudioChatAdmission{admission}, Transport: t,
			}
			completion.FixtureSpecialization = func(w http.ResponseWriter, r *http.Request, model string,
				body []byte, member chat.AdmissionMember, token string, start time.Time) bool {
				if model != audiochat.Model {
					return false
				}
				talk.ServeAdmitted(w, r, body, member, token, start)
				return true
			}
		}
		var realtimeRoute http.Handler
		if cfg.EnableRealtime {
			origin, err := chat.NewRealtimeWireFixtureWithKey(cfg.Mock, roots, 5*time.Second, provider)
			if err != nil {
				return err
			}
			realtimeRoute = realtimeHTTPFixture{enabled: true, state: l, slots: slots, origin: origin}
		}
		message := &messages.Handler{Transport: t, Ledger: admission, Slots: slots, EnableNonstream: true}
		// The old audio proofs settle durably but have not yet been ported
		// to explicit dispatch phase tracking. This binary is fixture-only.
		audio := audioAdmission{state: l}
		recognize := &asr.Handler{Admission: audio, Client: recognition, Slots: slots}
		speak := &tts.Handler{Ledger: audio, Client: speech, Slots: slots,
			LoadKey: func(context.Context) string { return provider }}
		dispatch := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.EscapedPath() {
			case "/healthz":
				if r.Method != http.MethodGet {
					w.Header().Set("Allow", http.MethodGet)
					w.WriteHeader(405)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				_, _ = io.WriteString(w, "{\"status\":\"ok\",\"mode\":\"synthetic-go-fixture\"}\n")
			case "/v1/models", "/step_plan/v1/models", "/v1/usage", "/step_plan/v1/usage":
				l.fixtureMemberInfo(w, r)
			case "/step_plan/v1/chat/completions", "/v1/chat/completions":
				completion.ServeHTTP(w, r)
			case "/step_plan/v1/messages", "/v1/messages":
				message.ServeHTTP(w, r)
			case "/step_plan/v1/realtime", rtFixturePath:
				if realtimeRoute == nil {
					http.NotFound(w, r)
					return
				}
				fixturePath(realtimeRoute, rtFixturePath)(w, r)
			case tts.StepPlanPath, tts.Route:
				fixturePath(speak, tts.Route)(w, r)
			case asr.StepPlanPath, asr.Route:
				fixturePath(recognize, asr.Route)(w, r)
			case manualDisposalPath:
				if !cfg.Provisioned || !cfg.ManualDisposal {
					http.NotFound(w, r)
					return
				}
				panel.manualDisposal(w, r)
			case "/logout", "/admin/logout", "/admin/key", "/user/key", "/admin", "/admin/", "/admin/user", "/admin/members", "/user", "/user/", "/user/keys", "/dashboard", "/dashboard/":
				panel.ServeHTTP(w, r)
			default:
				http.NotFound(w, r)
			}
		})
		return serveGatewayListener(ctx, cfg.Listen, fixtureMemberGuard(dispatch), func() error {
			if cfg.ActivateDispatchSchema {
				if err := l.activateDispatchSchema(ctx); err != nil {
					return fmt.Errorf("dispatch schema activation: %w", err)
				}
			}
			if err := l.recoverSynthetic(ctx); err != nil {
				return fmt.Errorf("fixture recovery: %w", err)
			}
			return nil
		}, ready)
	})
}

func serveGatewayListener(ctx context.Context, address string, handler http.Handler, beforeReady func() error, ready func(net.Addr) error) error {
	listener, err := net.Listen("tcp4", address)
	if err != nil {
		return fmt.Errorf("gateway listener: %w", err)
	}
	defer listener.Close()
	if beforeReady != nil {
		if err := beforeReady(); err != nil {
			return err
		}
	}
	ingress := &fixtureIngress{router: handler}
	reqCtx, cancelReq := context.WithCancel(context.Background())
	defer cancelReq()
	server := &http.Server{
		Handler: ingress, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 32 << 10,
		BaseContext: func(net.Listener) context.Context { return reqCtx },
	}
	ended := make(chan error, 1)
	go func() { ended <- server.Serve(listener) }()
	err = ready(listener.Addr())
	if err == nil {
		select {
		case <-ctx.Done():
		case serveErr := <-ended:
			if !errors.Is(serveErr, http.ErrServerClosed) {
				err = serveErr
			}
		}
	}
	ingress.stop()
	server.SetKeepAlivesEnabled(false)
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 125*time.Second)
	defer cancelDrain()
	// net/http ignores hijacked WebSockets. Trigger cancellation even
	// when Shutdown returns before an accepted WebSocket has drained.
	stopDeadline := context.AfterFunc(drainCtx, cancelReq)
	defer stopDeadline()
	shutdownErr := server.Shutdown(drainCtx)
	if shutdownErr != nil {
		cancelReq()
		_ = server.Close()
		err = errors.Join(err, shutdownErr)
	}
	// The ingress handler remains active across hijack and terminal
	// accounting. At the deadline, cancellation closes the wire
	// endpoints, then the service still waits for detached settlement.
	ingress.active.Wait()
	if shutdownErr == nil && drainCtx.Err() != nil {
		err = errors.Join(err, drainCtx.Err())
	}
	return err
}
