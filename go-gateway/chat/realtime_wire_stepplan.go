package chat

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/stepplan"
)

// StepPlanRealtime dials exactly the verified subscription WebSocket.
// Unlike the private v9 fixture, it has no caller-controlled address or trust
// configuration. It is not registered by this package.
type StepPlanRealtime struct {
	wire *realtimeFixture
	key  string
}

func NewStepPlanRealtime(key string) (*StepPlanRealtime, error) {
	return newStepPlanRealtime(key, nil, nil)
}

// The private dial and roots are only overridden by the local TLS test.
func newStepPlanRealtime(key string, dial func(context.Context, string, string) (net.Conn, error), roots *x509.CertPool) (*StepPlanRealtime, error) {
	if !stepplan.ValidProviderKey(key) {
		return nil, errRealtimeHandshake
	}
	return &StepPlanRealtime{
		wire: &realtimeFixture{
			addr: realtimeURIAuthority + ":443",
			host: realtimeURIAuthority,
			tls:  &tls.Config{MinVersion: tls.VersionTLS12, ServerName: realtimeURIAuthority, RootCAs: roots, NextProtos: []string{"http/1.1"}},
			wait: 15 * time.Second,
			dial: dial,
		},
		key: key,
	}, nil
}

func (f *StepPlanRealtime) Dial(ctx context.Context) (net.Conn, error) {
	if f == nil || f.wire == nil {
		return nil, errRealtimeHandshake
	}
	conn, input, closeWire, err := f.wire.upgrade(ctx, f.key)
	if err != nil {
		return nil, err
	}
	return &upgradedRealtimeWire{Conn: conn, buffered: input, close: closeWire}, nil
}
