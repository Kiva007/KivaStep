package chat

import (
	"context"
	"crypto/x509"
	"io"
	"net"
	"time"
)

// RealtimeWireFixture is the typed client-side adapter to the already-tested
// private v9 TLS/HTTP upgrade. It cannot address anything except a literal
// loopback HTTPS fixture, cannot take a credential, and is not registered
// with the production worker or any route.
type RealtimeWireFixture struct{ wire *realtimeFixture }

func NewRealtimeWireFixture(addr string, roots *x509.CertPool, wait time.Duration) (*RealtimeWireFixture, error) {
	t, err := newRealtimeFixture(addr, roots, wait)
	if err != nil {
		return nil, err
	}
	return &RealtimeWireFixture{wire: t}, nil
}

type upgradedRealtimeWire struct {
	net.Conn
	buffered io.Reader
	close func()
}

func (w *upgradedRealtimeWire) Read(dst []byte) (int, error) { return w.buffered.Read(dst) }
func (w *upgradedRealtimeWire) Close() error { w.close(); return nil }

func (f *RealtimeWireFixture) Dial(ctx context.Context) (net.Conn, error) {
	if f == nil || f.wire == nil {
		return nil, errRealtimeHandshake
	}
	conn, in, closeWire, err := f.wire.upgrade(ctx, "synthetic-provider-fixture-not-a-secret")
	if err != nil {
		return nil, err
	}
	return &upgradedRealtimeWire{Conn: conn, buffered: in, close: closeWire}, nil
}
