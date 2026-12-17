//go:build linux

package stateproof

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/audiochat"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
	"github.com/Kiva007/KivaStep/go-gateway/messages"
)

type gatewayTextAdmission interface {
	chat.Admission
	messages.Admission
}

// Credentials, TLS/upstream policy, ledger activation and HTTP trust policy
// are chosen by an entry point, not inferred by the route assembler. The
// caller must keep its active SQLite writer leases around the complete serve /
// drain lifecycle. A route whose policy is absent cannot be mounted.
type gatewayRuntimeDependencies struct {
	mode               string
	slots *chat.Slots
	transport          *chat.LocalTransport
	textAdmission      gatewayTextAdmission
	asrClient          *asr.Client
	asrAdmission       asr.Admission
	ttsClient          *tts.LocalClient
	ttsAdmission       tts.Ledger
	loadTTSKey         func(context.Context) string
	audioChatAdmission audiochat.Admission
	audioChatMembers   map[string]struct{}
	realtime           func(*chat.Slots) (http.Handler, error)
	memberInfo         http.Handler
	panel              http.Handler
	manual             http.Handler
	hostPolicy         func(http.Handler) http.Handler
	memberPolicy       func(http.Handler) http.Handler
}

func assembleGatewayRuntime(d gatewayRuntimeDependencies) (http.Handler, error) {
	const invalid = "incomplete gateway runtime dependencies"
	if d.mode == "" || d.transport == nil || d.textAdmission == nil ||
		d.asrClient == nil || d.asrAdmission == nil || d.ttsClient == nil ||
		d.ttsAdmission == nil || d.loadTTSKey == nil || d.memberInfo == nil ||
		d.panel == nil || d.hostPolicy == nil || d.memberPolicy == nil ||
		((d.audioChatAdmission == nil) != (len(d.audioChatMembers) == 0)) {
		return nil, errors.New(invalid)
	}
	slots := d.slots
	if slots==nil { slots=&chat.Slots{} }
	completion := &chat.Handler{Transport: d.transport, Ledger: d.textAdmission, Slots: slots, EnableNonstream: true}
	message := &messages.Handler{Transport: d.transport, Ledger: d.textAdmission, Slots: slots, EnableNonstream: true}
	recognize := &asr.Handler{Admission: d.asrAdmission, Client: d.asrClient, Slots: slots}
	speak := &tts.Handler{Ledger: d.ttsAdmission, Client: d.ttsClient, Slots: slots, LoadKey: d.loadTTSKey}
	if d.audioChatAdmission != nil {
		talk := &audiochat.Handler{
			Enabled: true, Members: maps.Clone(d.audioChatMembers),
			Ledger: d.audioChatAdmission, Transport: d.transport,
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
	var realtime http.Handler
	if d.realtime != nil {
		var err error
		realtime, err = d.realtime(slots)
		if err != nil {
			return nil, err
		}
		if realtime == nil {
			return nil, errors.New(invalid)
		}
	}
	const realtimePath = "/v1/realtime"
	realtime = optionalGatewayRoute(realtime)
	manual := optionalGatewayRoute(d.manual)
	rt := gatewayLocalPath(realtime, realtimePath)
	ttsRoute, asrRoute := gatewayLocalPath(speak, tts.Route), gatewayLocalPath(recognize, asr.Route)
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
			_ = json.NewEncoder(w).Encode(struct {
				Status string `json:"status"`
				Mode string `json:"mode"`
			}{"ok", d.mode})
		case "/v1/models", "/step_plan/v1/models", "/v1/usage", "/step_plan/v1/usage":
			d.memberInfo.ServeHTTP(w, r)
		case "/step_plan/v1/chat/completions", "/v1/chat/completions":
			completion.ServeHTTP(w, r)
		case "/step_plan/v1/messages", "/v1/messages":
			message.ServeHTTP(w, r)
		case "/step_plan/v1/realtime", realtimePath:
			rt.ServeHTTP(w, r)
		case tts.StepPlanPath, tts.Route:
			ttsRoute.ServeHTTP(w, r)
		case asr.StepPlanPath, asr.Route:
			asrRoute.ServeHTTP(w, r)
		case manualDisposalPath:
			manual.ServeHTTP(w, r)
		case "/logout", "/admin/logout", "/admin/key", "/user/key", "/admin", "/admin/", "/admin/user", "/admin/members", "/user", "/user/", "/user/keys", "/dashboard", "/dashboard/":
			d.panel.ServeHTTP(w, r)
		default:
			http.NotFound(w, r)
		}
	})
	router := d.memberPolicy(dispatch)
	if router == nil {
		return nil, errors.New(invalid)
	}
	router = d.hostPolicy(router)
	if router == nil {
		return nil, errors.New(invalid)
	}
	return router, nil
}

func optionalGatewayRoute(h http.Handler) http.Handler {
	if h == nil {
		return http.HandlerFunc(http.NotFound)
	}
	return h
}

func gatewayLocalPath(h http.Handler, local string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		copy := r.Clone(r.Context())
		copy.URL.Path, copy.URL.RawPath = local, ""
		h.ServeHTTP(w, copy)
	}
}

type gatewayDrain struct {
	mu     sync.Mutex
	closed bool
	active sync.WaitGroup
	router http.Handler
}

func (g *gatewayDrain) stop() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

func (g *gatewayDrain) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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

	g.router.ServeHTTP(w, r)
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
	ingress := &gatewayDrain{router: handler}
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
