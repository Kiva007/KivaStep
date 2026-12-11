package stateproof

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// Real mock-route entry point and synthetic durable ledger hooks. The body
// used to be rejected by default; opt-in is local to this test server.
func TestSyntheticChatNonstreamRouteDurableFinalize(t *testing.T) {
	const key = "synthetic-nonstream-vertical"
	const path = "/step_plan/v1/chat/completions"
	const body = `{"model":"step-5","stream":false,"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]}`
	const reply = `{"id":"fixture-nonstream","model":"step-5","choices":[{"message":{"content":"complete synthetic result"}}],"usage":{"prompt_tokens":69,"completion_tokens":5,"total_tokens":74,"prompt_tokens_details":{"cached_tokens":30}}}`
	for _, tc := range []struct {
		name, drop, upstream, reason, disposition string
		upstreamStatus, clientStatus              int
	}{
		{"complete", "", reply, "complete_usage", "settled", 200, 200},
		{"lost Finish ACK", "finish", reply, "complete_usage", "settled", 200, 503},
		{"truncated JSON", "", `{"model":"step-5","usage":`, "upstream_bad_response", "unknown", 200, 502},
		{"missing usage", "", `{"model":"step-5","choices":[{"message":{"content":"fixture"}}]}`, "complete_no_usage", "unknown", 200, 200},
		{"upstream rejected", "", `{"error":{"message":"synthetic upstream refused"}}`, "upstream_http_429", "released", 429, 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sends atomic.Int64
			upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sends.Add(1)
				raw, err := io.ReadAll(io.LimitReader(r.Body, 4096))
				if err != nil || r.URL.RequestURI() != path || r.Method != http.MethodPost ||
					r.Header.Get("Authorization") != "Bearer "+key ||
					strings.Contains(string(raw), "stream_options") || !strings.Contains(string(raw), `"stream":false`) {
					t.Error("wrong fixed nonstream upstream URL, credential or payload")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.upstreamStatus)
				_, _ = io.WriteString(w, tc.upstream)
			}))
			t.Cleanup(upstream.Close)
			cfg := upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			cfg.InsecureSkipVerify = false
			tr, err := chat.NewLocalTransport(chat.LocalTransportConfig{
				Authority: strings.TrimPrefix(upstream.URL, "https://"), MockKey: key,
				TLS: cfg, FirstEvent: time.Second, Idle: time.Second, Connect: time.Second,
			})
			mustError(t, err, nil)

			state, _ := rpcFixture(t, 2*time.Second)
			ctx := context.Background()
			tx, err := state.state.db.BeginTx(ctx, nil)
			mustError(t, err, nil)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, "UPDATE members SET budget=1500 WHERE id='member-x'")
			mustError(t, err, nil)
			mustError(t, tx.Commit(), nil)
			id := strings.Repeat("b", 32)
			h := &chat.Handler{Ledger: sliceAdmission{state: state, discard: tc.drop}, Transport: tr, EnableNonstream: true}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r = r.WithContext(context.WithValue(r.Context(), sliceContextKey{}, &sliceInvocation{id: id}))
				h.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
			mustError(t, err, nil)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer ksm_fixture_x")
			client := *server.Client()
			client.Timeout = 4 * time.Second
			resp, err := client.Do(req)
			mustError(t, err, nil)
			defer resp.Body.Close()
			raw, err := io.ReadAll(io.LimitReader(resp.Body, 8192))
			mustError(t, err, nil)
			if resp.StatusCode != tc.clientStatus || sends.Load() != 1 || resp.Header.Get("X-Request-Id") != id {
				t.Fatalf("unexpected client status=%d dispatches=%d", resp.StatusCode, sends.Load())
			}
			switch tc.clientStatus {
			case 200, 429:
				if string(raw) != tc.upstream {
					t.Fatalf("complete upstream payload not delivered unchanged: %q", raw)
				}
			case 502:
				if !strings.Contains(string(raw), "upstream_unavailable") || strings.Contains(string(raw), `"usage":`) {
					t.Fatalf("partial payload leaked to the client: %q", raw)
				}
			case 503:
				if !strings.Contains(string(raw), "ledger_unavailable") || strings.Contains(string(raw), "complete synthetic result") {
					t.Fatalf("ambiguous settlement leaked terminal success: %q", raw)
				}
			}
			var rows, hold int64
			mustError(t, state.state.db.QueryRowContext(ctx, "SELECT count(*) FROM requests WHERE member_id='member-x'").Scan(&rows), nil)
			var status, reason string
			var consumed, latency, ttft *int64
			err = state.state.db.QueryRowContext(ctx, "SELECT reserved,consumed,status,settle_reason,latency_ms,ttft_ms FROM requests WHERE id=?", id).Scan(&hold, &consumed, &status, &reason, &latency, &ttft)
			mustError(t, err, nil)
			if latency == nil || (status != "released" && (ttft == nil || *ttft != *latency)) {
				t.Fatalf("nonstream timing not mapped: latency=%v ttft=%v", latency, ttft)
			}
			if rows != 1 || hold != 1374 || status != tc.disposition || reason != tc.reason ||
				(status == "settled" && (consumed == nil || *consumed != 394)) || (status != "settled" && consumed != nil) {
				t.Fatalf("wrong durable ledger: rows=%d hold=%d status=%q reason=%q debit=%v", rows, hold, status, reason, consumed)
			}
		})
	}
}
