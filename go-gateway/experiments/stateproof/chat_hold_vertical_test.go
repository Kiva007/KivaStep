package stateproof

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// Cases use the exact independent Python oracle's reservation goldens, not
// Go's own estimate. The fixture counts wire requests and inspects SQLite.
func TestChatHoldOracleBudgetVertical(t *testing.T) {
	const path = "/step_plan/v1/chat/completions"
	const key = "synthetic-upstream-key"
	const body = `{"model":"step-5","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]`
	for _, tc := range []struct {
		name, extension string
		budget, hold    int64
		usage           bool
	}{
		{"absent", "", 1500, 1367, false},
		{"empty", `,"stream_options":{}`, 1500, 1507, false},
		{"explicit_false", `,"stream_options":{"include_usage":false}`, 1500, 1654, false},
		{"explicit_true", `,"stream_options":{"include_usage":true}`, 1660, 1647, true},
		{"exponent_rounding", `,"fixture_num":1e-7`, 1500, 1507, false},
		{"integral_float", `,"fixture_num":1.00`, 1500, 1493, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var upstreamCalls atomic.Int64
			mock := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upstreamCalls.Add(1)
				if r.Method != "POST" || r.URL.Path != path || r.Header.Get("Authorization") != "Bearer "+key {
					t.Error("wrong synthetic dispatch")
					w.WriteHeader(400)
					return
				}
				var got struct {
					Options struct {
						Include bool `json:"include_usage"`
					} `json:"stream_options"`
					Number json.RawMessage `json:"fixture_num"`
				}
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !got.Options.Include {
					t.Error("missing forced upstream usage")
				}
				if tc.name == "integral_float" && string(got.Number) != "1.0" {
					t.Error("incorrect normalized numeric wire representation")
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"id\":\"fixture-5\",\"model\":\"step-5\",\"choices\":[{\"delta\":{\"content\":\"synthetic result\"}}]}\n\n"+
					"data: {\"id\":\"fixture-5\",\"model\":\"step-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":69,\"completion_tokens\":5,\"total_tokens\":74,\"prompt_tokens_details\":{\"cached_tokens\":30}}}\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(mock.Close)
			tlsCfg := mock.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			if tlsCfg.RootCAs == nil {
				t.Fatal("synthetic TLS root missing")
			}
			tlsCfg.InsecureSkipVerify = false
			tr, err := chat.NewLocalTransport(chat.LocalTransportConfig{
				Authority: strings.TrimPrefix(mock.URL, "https://"), MockKey: key, TLS: tlsCfg,
				FirstEvent: time.Second, Idle: time.Second, Connect: time.Second,
			})
			mustError(t, err, nil)

			// The synthetic RPC whitelist permits only its predefined fixture
			// identities. Unlike member-a, member-x has no seeded requests.
			const member, memberToken = "member-x", "ksm_fixture_x"
			state, _ := rpcFixture(t, 2*time.Second)
			ctx := context.Background()
			tx, err := state.state.db.BeginTx(ctx, nil)
			mustError(t, err, nil)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, "UPDATE members SET budget=? WHERE id=?", tc.budget, member)
			mustError(t, err, nil)
			mustError(t, tx.Commit(), nil)
			call := &sliceInvocation{id: strings.Repeat("a", 32)}
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body+tc.extension+"}"))
			req.Header.Set("Authorization", "Bearer "+memberToken)
			req.Header.Set("Content-Type", "application/json")
			req = req.WithContext(context.WithValue(req.Context(), sliceContextKey{}, call))
			out := httptest.NewRecorder()
			(&chat.Handler{Ledger: sliceAdmission{state: state}, Transport: tr}).ServeHTTP(out, req)

			if tc.hold > tc.budget {
				var rows int
				err = state.state.db.QueryRowContext(ctx, "SELECT count(*) FROM requests WHERE member_id=?", member).Scan(&rows)
				if err != nil || rows != 0 || upstreamCalls.Load() != 0 ||
					out.Code != 429 || !strings.Contains(out.Body.String(), "member_budget_exhausted") {
					t.Fatalf("rejection mismatch: status=%d rows=%d calls=%d err=%v", out.Code, rows, upstreamCalls.Load(), err)
				}
				return
			}
			var hold, consumed int64
			var status string
			err = state.state.db.QueryRowContext(ctx, "SELECT reserved,consumed,status FROM requests WHERE id=?", call.id).Scan(&hold, &consumed, &status)
			if err != nil || hold != tc.hold || consumed != 394 || status != "settled" || upstreamCalls.Load() != 1 {
				t.Fatalf("ledger mismatch: hold=%d consumed=%d status=%s calls=%d err=%v", hold, consumed, status, upstreamCalls.Load(), err)
			}
			data := out.Body.String()
			if out.Code != 200 || !strings.Contains(data, "data: [DONE]") || strings.Contains(data, "prompt_tokens") != tc.usage {
				t.Fatalf("client usage visibility mismatch: HTTP %d", out.Code)
			}
		})
	}
}
