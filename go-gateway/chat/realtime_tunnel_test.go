package chat

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const v9TestKey = "synthetic-provider-fixture-not-a-secret"

func testRT(t *testing.T, h http.HandlerFunc) (*httptest.Server, *realtimeFixture) {
	t.Helper()
	origin := httptest.NewTLSServer(h)
	t.Cleanup(origin.Close)
	roots := x509.NewCertPool()
	roots.AddCert(origin.Certificate())
	tr, err := newRealtimeFixture(strings.TrimPrefix(origin.URL, "https://"), roots, 350*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	return origin, tr
}

func TestRealtimeFixtureCannotAddressNonLoopbackOrSkipTrust(t *testing.T) {
	roots := x509.NewCertPool()
	for _, host := range []string{realtimeURIAuthority + ":443", "192.0.2.1:443", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:443/path"} {
		if _, err := newRealtimeFixture(host, roots, time.Second); err == nil {
			t.Fatalf("accepted invalid origin %s", host)
		}
	}
	if _, err := newRealtimeFixture("127.0.0.1:443", nil, time.Second); err == nil {
		t.Fatal("accepted missing fixture trust roots")
	}
	for _, mode := range []string{"untrusted-ca", "wrong-host"} {
		t.Run(mode, func(t *testing.T) {
			var hits atomic.Int64
			_, tr := testRT(t, func(_ http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
			})
			if mode == "untrusted-ca" {
				tr.tls.RootCAs = x509.NewCertPool()
			} else {
				tr.tls.ServerName = "invalid-fixture-server-name"
			}
			if _, _, _, err := tr.upgrade(context.Background(), v9TestKey); err == nil {
				t.Fatal("TLS verification did not reject fixture")
			}
			if hits.Load() != 0 {
				t.Fatal("credential crossed failed TLS")
			}
		})
	}
}

func TestRealtimeUpgradeChecksRequiredHeadersAndDeadline(t *testing.T) {
	for _, mode := range []string{"normal", "wrong-key", "duplicate", "missing-connection", "extension", "redirect", "silent", "overflow"} {
		t.Run(mode, func(t *testing.T) {
			var hits atomic.Int64
			_, tr := testRT(t, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				c, rw, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				defer rw.Flush()
				if r.RequestURI != realtimeURIPath || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer "+v9TestKey {
					t.Error("unexpected Upgrade request contract")
				}
				digest := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + websocketGUID))
				accept := base64.StdEncoding.EncodeToString(digest[:])
				switch mode {
				case "redirect":
					_, _ = io.WriteString(rw, "HTTP/1.1 307 Redirect\r\nLocation: /v1/realtime\r\n\r\n")
					return
				case "silent":
					_, _ = c.Read(make([]byte, 1)) // stops when fixture deadline closes our peer
					return
				case "wrong-key":
					accept = "wrong-accept"
				}
				_, _ = io.WriteString(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n")
				if mode != "missing-connection" {
					_, _ = io.WriteString(rw, "Connection: keep-alive, Upgrade\r\n")
				}
				if mode == "extension" {
					_, _ = io.WriteString(rw, "Sec-WebSocket-Extensions: permessage-deflate\r\n")
				}
				if mode == "overflow" {
					_, _ = io.WriteString(rw, "X-Huge: "+strings.Repeat("x", 70*1024)+"\r\n")
				}
				if mode == "duplicate" {
					_, _ = fmt.Fprintf(rw, "Sec-WebSocket-Accept: %s\r\n", accept)
				}
				_, _ = fmt.Fprintf(rw, "Sec-WebSocket-Accept: %s\r\n\r\n\x81\x02{}\x89\x00", accept)
			})
			_, payload, clean, err := tr.upgrade(context.Background(), v9TestKey)
			if mode != "normal" {
				if clean != nil {
					clean()
					t.Fatal("bad HTTP Upgrade accepted")
				}
				if err == nil || hits.Load() != 1 {
					t.Fatalf("expected exactly one rejected Upgrade, err=%v hits=%d", err, hits.Load())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer clean()
			out, err := io.ReadAll(payload)
			if err != nil || !bytes.Equal(out, []byte("\x81\x02{}\x89\x00")) || hits.Load() != 1 {
				t.Fatalf("buffered WS wire was lost: len=%d err=%v", len(out), err)
			}
		})
	}
}

func TestRealtimePrivatePeerCloseCancelsInProgressUpgrade(t *testing.T) {
	originWaiting, originClosed := make(chan struct{}), make(chan struct{})
	_, tr := testRT(t, func(w http.ResponseWriter, r *http.Request) {
		c, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		close(originWaiting)
		_, _ = c.Read(make([]byte, 1))
		close(originClosed)
	})
	tr.wait = 5 * time.Second
	client, worker := net.Pipe()
	defer client.Close()
	go tr.serve(worker)
	_ = client.SetDeadline(time.Now().Add(2 * time.Second))
	if err := writeWire(client, wireHello, []byte(realtimeFixtureHello)); err != nil {
		t.Fatal(err)
	}
	if k, got, e := readWire(client, 128); e != nil || k != wireHelloAck || string(got) != realtimeFixtureHello {
		t.Fatalf("v9 handshake did not acknowledge: kind=%d err=%v", k, e)
	}
	if err := writeWire(client, wireStart, []byte(`{"version":9,"credential":"synthetic-provider-fixture-not-a-secret"}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-originWaiting:
	case <-time.After(time.Second):
		t.Fatal("origin upgrade not reached")
	}
	_ = client.Close()
	select {
	case <-originClosed:
	case <-time.After(time.Second):
		t.Fatal("origin TLS connection was not closed before its deadline")
	}
}

type rtCountingSource struct{ reads atomic.Int64 }

func (r *rtCountingSource) Read(p []byte) (int, error) {
	if len(p) > realtimeCopySize {
		return 0, errorsForTest
	}
	if r.reads.Add(1) > 3 {
		return 0, io.EOF
	}
	clear(p)
	return len(p), nil
}

var errorsForTest = fmt.Errorf("oversized read")

func TestRealtimeCopyBackpressureAndBounds(t *testing.T) {
	src := new(rtCountingSource)
	dst, peer := net.Pipe()
	defer peer.Close()
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		defer dst.Close()
		realtimeCopy(dst, src, make([]byte, realtimeCopySize))
	}()
	deadline := time.Now().Add(100 * time.Millisecond)
	for src.reads.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if src.reads.Load() != 1 {
		t.Fatalf("copy read ahead instead of applying backpressure: %d reads", src.reads.Load())
	}
	if n, err := io.Copy(io.Discard, peer); err != nil || n != 3*realtimeCopySize {
		t.Fatalf("bounded result: %d bytes, err=%v", n, err)
	}
	<-copied
}

func TestRealtimeV9RefusesNonFixtureCredentialBeforeDial(t *testing.T) {
	var hits atomic.Int64
	_, tr := testRT(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) })
	client, worker := net.Pipe()
	defer client.Close()
	go tr.serve(worker)
	_ = client.SetDeadline(time.Now().Add(time.Second))
	if err := writeWire(client, wireHello, []byte(realtimeFixtureHello)); err != nil {
		t.Fatal(err)
	}
	if kind, _, err := readWire(client, 128); err != nil || kind != wireHelloAck {
		t.Fatalf("could not negotiate fixture, kind=%d err=%v", kind, err)
	}
	if err := writeWire(client, wireStart, []byte(`{"version":9,"credential":"nonfixture-provider-value"}`)); err != nil {
		t.Fatal(err)
	}
	if kind, raw, err := readWire(client, 128); err != nil || kind != wireFailure || string(raw) != "go_worker_ipc_failure" {
		t.Fatalf("fixture did not fail closed, kind=%d err=%v", kind, err)
	}
	if hits.Load() != 0 {
		t.Fatal("non-fixture credential reached upgrade")
	}
}
