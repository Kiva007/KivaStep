package chat

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestNonstreamDeadlineIncludesTLSHandshake(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan struct{})
	go func() {
		c, err := listener.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		close(accepted)
		// Read but never respond to ClientHello. Nothing reaches HTTP.
		_, _ = io.Copy(io.Discard, c)
	}()
	tr, err := NewLocalTransport(LocalTransportConfig{Authority: listener.Addr().String(),
		FirstEvent: time.Second, Idle: time.Second, Connect: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	tr.transport.nonstreamDeadline = 100 * time.Millisecond
	started := time.Now()
	_, err = tr.transport.openNonstream(context.Background(), []byte("{}"), "")
	var timeout net.Error
	if elapsed := time.Since(started); elapsed > 700*time.Millisecond ||
		(!errors.Is(err, errUpstreamTimeout) && !(errors.As(err, &timeout) && timeout.Timeout())) {
		t.Fatalf("whole response deadline didn't bound TLS handshake: %v (%v)", err, elapsed)
	}
	select {
	case <-accepted:
	default:
		t.Fatal("test did not exercise TLS handshake")
	}
}

func TestNonstreamUnexpectedEOFWithAdvertisedLength(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	s := &session{ctx: ctx, cancel: cancel, idle: time.Second, resp: &http.Response{
		ContentLength: 100,
		Body:          io.NopCloser(erroringBody{}),
	}}
	got, err := s.nonstreamBody(1024)
	if !errors.Is(err, errInvalidJSONWire) || got != nil {
		t.Fatalf("unexpected result: %q %v", got, err)
	}
}

type erroringBody struct{}

func (erroringBody) Read(p []byte) (int, error) {
	return copy(p, []byte(`{"choices":[]}`)), io.ErrUnexpectedEOF
}

func TestUpgradedWorkerStillNegotiatesV2BeforeRead(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	transport := &chatTransport{nonstreamDeadline: 110 * time.Second}
	go serveWorker(s, fixtureV2Hello, transport, "", workerOperations{chatNonstream: fixtureV3Hello})
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if err := writeWire(c, wireHello, []byte(fixtureV2Hello)); err != nil {
		t.Fatal(err)
	}
	k, reply, err := readWire(c, 128)
	if err != nil || k != wireHelloAck || string(reply) != fixtureV2Hello {
		t.Fatalf("upgraded worker could not negotiate existing SSE v2: %d, %v", k, err)
	}
	// Close before Start. This test does not make any HTTP or paid requests.
}
