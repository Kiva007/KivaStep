//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"maps"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
	"github.com/Kiva007/KivaStep/go-gateway/probe"
)

type gatewayProviderClients struct {
	chat          *chat.LocalTransport
	probe         *probe.Client
	asr           *asr.Client
	tts           *tts.LocalClient
	realtime      func(context.Context) (net.Conn, error)
}

func newFixtureProviderClients(mock, key string, roots *x509.CertPool, realtime bool) (gatewayProviderClients, error) {
	var clients gatewayProviderClients
	var err error
	clients.chat, err = chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: mock, MockKey: key,
		TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		FirstEvent: 100*time.Second, Idle: 15*time.Second, Connect: 5*time.Second,
	})
	if err != nil { return gatewayProviderClients{}, err }
	clients.probe, err = probe.NewLoopbackClient(mock, roots)
	if err != nil { return gatewayProviderClients{}, err }
	clients.asr, err = asr.NewLoopbackClient(mock, key, roots)
	if err != nil { return gatewayProviderClients{}, err }
	clients.tts, err = tts.NewLocalClient("https://"+mock, roots)
	if err != nil { return gatewayProviderClients{}, err }
	if realtime {
		dialer, err := chat.NewRealtimeWireFixtureWithKey(mock, roots, 5*time.Second, key)
		if err != nil { return gatewayProviderClients{}, err }
		clients.realtime = dialer.Dial
	}
	return clients, nil
}

// newFixedProviderClients has no user-selected URL, proxy, CA or fallback.
// Constructing these clients does not dial. Guarded release and its rehearsal select them.
func newFixedProviderClients(key string) (gatewayProviderClients, error) {
	text, err := chat.NewStepPlanTransport(key)
	if err != nil { return gatewayProviderClients{}, err }
	recognition, err := asr.NewStepPlanClient(key)
	if err != nil { return gatewayProviderClients{}, err }
	realtime, err := chat.NewStepPlanRealtime(key)
	if err != nil { return gatewayProviderClients{}, err }
	return gatewayProviderClients{
		chat: text, probe: probe.NewStepPlanClient(), asr: recognition,
		tts: tts.NewStepPlanClient(), realtime: realtime.Dial,
	}, nil
}

// CheckInstalledFixedProviderFactory checks the fixed-client build boundary
// using only the existing installed-mode *fixture* credential reader. It
// never opens SQLite, listens, probes, or sends an inference request.
func CheckInstalledFixedProviderFactory(cfg DeploymentConfig) error {
	if os.Geteuid() == 0 || cfg.Mode != "isolated-installed" || !cfg.valid() {
		return errors.New("fixed provider preflight requires installed isolation")
	}
	provider, _, key, err := loadInstalledFixture(cfg.Installed.StateRoot)
	if err != nil {
		return err
	}
	defer clear(key)
	clients, err := newFixedProviderClients(provider)
	if err != nil || clients.chat == nil || clients.probe == nil || clients.asr == nil || clients.tts == nil || clients.realtime == nil {
		return errors.New("fixed provider client assembly failed")
	}
	return nil
}

func newGatewayRealtimeRoute(l *ledger, slots *chat.Slots, dial func(context.Context) (net.Conn,error), provider string,
	ingress func(*http.Request) bool, allowedToken func(string) bool, members map[string]struct{}) realtimeRoute {
	if l == nil || provider == "" || allowedToken == nil {
		return realtimeRoute{}
	}
	allow := maps.Clone(members)
	secret := []byte(provider)
	return realtimeRoute{
		state: l, slots: slots, ingress: ingress, dial: dial,
		authenticate: func(ctx context.Context, key string) (chat.AdmissionMember,error) {
			if !allowedToken(key) {
				return chat.AdmissionMember{}, messagesRejection(denied)
			}
			return (messagesAdmission{state:l}).Authenticate(ctx, key)
		},
		allowedMember: func(member string) bool {
			_, ok := allow[member]
			return ok
		},
		originFrameOK: func(frame []byte) bool { return !bytes.Contains(frame, secret) },
	}
}

// The isolated entry still refuses any non-loopback ingress.
func realtimeFixtureIngress(r *http.Request) bool {
	return rtLoopback(r.Host) && rtLoopback(r.RemoteAddr)
}
