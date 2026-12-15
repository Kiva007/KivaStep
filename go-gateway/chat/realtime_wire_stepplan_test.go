package chat

import (
	"context"
	"crypto/sha1"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/internal/teststepplan"
)

func TestFixedStepPlanRealtimeUpgrade(t *testing.T) {
	const key = "fixture-stepplan-provider-test-only"
	if _, err := NewStepPlanRealtime("bad\r\nHeader: injected"); err == nil {
		t.Fatal("accepted unsafe provider key")
	}
	for _, mode := range []string{"upgrade", "redirect", "invalid-proof", "untrusted"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
			var received atomic.Int32
			roots, dial := teststepplan.Start(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received.Add(1)
				if r.Method != "GET" || r.URL.RequestURI() != realtimeURIPath || r.Proto != "HTTP/1.1" ||
					r.Host != teststepplan.Host || r.TLS.ServerName != teststepplan.Host ||
					r.Header.Get("Authorization") != "Bearer "+key || !headerHasToken(r.Header.Get("Connection"), "upgrade") {
					t.Error("unexpected fixed-origin Realtime request")
				}
				if mode == "redirect" {
					http.Redirect(w, r, "/v1/realtime", 307)
					return
				}
				c, rw, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				proof := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + websocketGUID))
				accept := base64.StdEncoding.EncodeToString(proof[:])
				if mode == "invalid-proof" {
					accept = "not-the-expected-proof"
				}
				_, _ = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n\x81\x02OK", accept)
				_ = rw.Flush()
			}))
			if mode == "untrusted" {
				roots = x509.NewCertPool()
			}
			client, err := newStepPlanRealtime(key, dial, roots)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, err := client.Dial(ctx)
			if mode == "upgrade" {
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				var first [4]byte
				if _, err := io.ReadFull(conn, first[:]); err != nil || string(first[:]) != "\x81\x02OK" {
					t.Fatalf("lost buffered first frame: %x, %v", first, err)
				}
			} else if err == nil || conn != nil {
				t.Fatal("accepted a non-verified WebSocket")
			}
			want := int32(1)
			if mode == "untrusted" {
				want = 0
			}
			if received.Load() != want {
				t.Fatalf("received %d requests, want %d", received.Load(), want)
			}
		})
	}
}
