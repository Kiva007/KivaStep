package stateproof

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

func TestSyntheticChatUpstreamEvidencePreventsUnknownRelease(t *testing.T) {
	const path = "/step_plan/v1/chat/completions"
	const upstreamKey = "synthetic-chat-evidence-key"
	const body = `{"model":"step-5","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"fixture"}]}`
	for _, tc := range []struct {
		name, header, frame, wantID string
	}{
		{"header_only", "upstream-header", "", "upstream-header"},
		{"protocol_over_header", "upstream-header", "chatcmpl-origin", "chatcmpl-origin"},
		{"reject_invalid_header", "not an id", "", ""},
		{"missing_id", "", "", ""},
		{"echoed_key_in_header", "id-" + upstreamKey, "", ""},
		{"echoed_key_in_frame_uses_header", "upstream-header", "id-" + upstreamKey, "upstream-header"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int64
			upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				if r.Method != http.MethodPost || r.URL.Path != path || r.Header.Get("Authorization") != "Bearer "+upstreamKey {
					t.Error("request did not stay on the synthetic Step Plan origin")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if tc.header != "" {
					w.Header().Set("X-Request-Id", tc.header)
				}
				if tc.frame != "" {
					_, _ = fmt.Fprintf(w, "data: {\"id\":%q,\"model\":\"step-5\",\"choices\":[{\"delta\":{\"content\":\"fixture\"}}]}\n\n", tc.frame)
				}
				// No usage or DONE, but provider identification is still
				// useful evidence that the request reached the origin.
			}))
			t.Cleanup(upstream.Close)
			cfg := upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			cfg.InsecureSkipVerify = false
			tr, err := chat.NewLocalTransport(chat.LocalTransportConfig{
				Authority: strings.TrimPrefix(upstream.URL, "https://"), MockKey: upstreamKey,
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

			id := strings.Repeat("c", 32)
			handler := &chat.Handler{Transport: tr, Ledger: sliceAdmission{state: state}}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r = r.WithContext(context.WithValue(r.Context(), sliceContextKey{}, &sliceInvocation{id: id}))
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
			mustError(t, err, nil)
			req.Header.Set("Authorization", "Bearer ksm_fixture_x")
			req.Header.Set("Content-Type", "application/json")
			client := *server.Client()
			client.Timeout = 4 * time.Second
			resp, err := client.Do(req)
			mustError(t, err, nil)
			defer resp.Body.Close()
			out, err := io.ReadAll(io.LimitReader(resp.Body, 8192))
			mustError(t, err, nil)
			if resp.StatusCode != http.StatusOK || attempts.Load() != 1 || strings.Contains(string(out), "[DONE]") {
				t.Fatalf("unexpected status=%d sends=%d or terminal marker", resp.StatusCode, attempts.Load())
			}

			var status string
			var debit, probe sql.NullInt64
			var providerID sql.NullString
			err = state.state.db.QueryRowContext(ctx, `SELECT status, consumed, probe_delta, upstream_request_id
FROM requests WHERE id=?`, id).Scan(&status, &debit, &probe, &providerID)
			mustError(t, err, nil)
			if status != "unknown" || debit.Valid || probe.Valid ||
				providerID.Valid != (tc.wantID != "") || providerID.String != tc.wantID {
				t.Fatalf("unexpected evidence; status=%q debit=%v probe=%v accepted=%t",
					status, debit.Valid, probe.Valid, providerID.Valid)
			}
			outcome, err := state.state.applyDisposal(ctx, id)
			mustError(t, err, nil)
			wantDisposition := disposalReview
			if tc.wantID == "" {
				wantDisposition = disposalReleased // Legacy missing-evidence rule, not proof of no billing.
			}
			if outcome.state != wantDisposition {
				t.Fatalf("disposition=%s want=%s", outcome.state, wantDisposition)
			}
		})
	}
}
