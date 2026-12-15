package tts

import (
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/internal/teststepplan"
)

func TestFixedStepPlanTTSTransport(t *testing.T) {
	const key = "fixture-stepplan-provider-test-only"
	for _, tc := range []struct {
		name string
		wantStatus string
		wantReason string
		wantCalls int32
	}{
		{"trickle", "settled", "tts_complete", 1},
		{"redirect", "released", "upstream_http_307", 1},
		{"invalid-key", "released", "upstream_key_invalid", 0},
		{"untrusted", "unknown", "upstream_unavailable", 0},
		{"idle", "unknown", "upstream_timeout", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
			var posts atomic.Int32
			roots, dial := teststepplan.Start(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				if r.Method != "POST" || r.URL.RequestURI() != StepPlanPath || r.ProtoMajor != 1 ||
					r.Host != teststepplan.Host || r.TLS.ServerName != teststepplan.Host ||
					r.Header.Get("Authorization") != "Bearer "+key {
					t.Error("unexpected fixed-origin TTS request")
				}
				switch tc.name {
				case "redirect":
					http.Redirect(w, r, "/v1/audio/speech", 307)
				case "idle":
					w.Header().Set("Content-Type", "audio/mpeg")
					w.(http.Flusher).Flush()
					time.Sleep(1100*time.Millisecond)
				default:
					w.Header().Set("Content-Type", "audio/mpeg")
					w.(http.Flusher).Flush()
					for _, chunk := range []string{"ID3", "a", "b", "c", "d"} {
						time.Sleep(190*time.Millisecond)
						_, _ = fmt.Fprint(w, chunk)
						w.(http.Flusher).Flush()
					}
				}
			}))
			const idle = 750*time.Millisecond
			credential := key
			if tc.name == "invalid-key" {
				credential = "bad\r\nHeader: injected"
			}
			if tc.name == "untrusted" {
				roots = x509.NewCertPool()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			got := fixedStepPlanClient(dial, roots, idle).synthesize(ctx, speech{wire: []byte("{}"), chars: 1, credits: 580}, credential)
			if got.outcome.Status != tc.wantStatus || got.outcome.Reason != tc.wantReason || posts.Load() != tc.wantCalls {
				t.Fatalf("status=%s reason=%s calls=%d", got.outcome.Status, got.outcome.Reason, posts.Load())
			}
			if tc.name == "trickle" && (got.outcome.Consumed == nil || *got.outcome.Consumed != 580 || string(got.audio) != "ID3abcd") {
				t.Fatal("complete audio did not settle once")
			}
		})
	}
}
