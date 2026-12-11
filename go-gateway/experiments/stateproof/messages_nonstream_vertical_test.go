package stateproof

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
	"github.com/Kiva007/KivaStep/go-gateway/messages"
)

type wholeMessageWitness struct {
	http.ResponseWriter
	onHeader func(int)
}

func (w wholeMessageWitness) WriteHeader(status int) {
	w.onHeader(status)
	w.ResponseWriter.WriteHeader(status)
}

func TestSyntheticMessagesNonstreamSQLiteFinishBeforeReply(t *testing.T) {
	const response = `{"id":"msg-nonstream","type":"message","role":"assistant","model":"step-5","stop_reason":"end_turn","content":[{"type":"text","text":"fixture reply"}],"usage":{"input_tokens":20,"output_tokens":2,"cache_read_input_tokens":8,"cache_creation_input_tokens":0}}`
	for _, dropAck := range []bool{false, true} {
		name := "normal"
		if dropAck {
			name = "lost_ack"
		}
		t.Run(name, func(t *testing.T) {
			l, _ := seedMessagesFixture(t, 1384) // hold 1374 + existing use 10
			var sends atomic.Int64
			origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sends.Add(1)
				if r.Method != http.MethodPost || r.URL.Path != messagePath ||
					r.Header.Get("Authorization") != "Bearer fixture-messages-upstream" ||
					r.Header.Get("X-Api-Key") != "" {
					t.Error("unexpected origin request")
					w.WriteHeader(400)
					return
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, response)
			}))
			t.Cleanup(origin.Close)
			cfg := origin.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			cfg.InsecureSkipVerify = false
			transport, err := chat.NewLocalTransport(chat.LocalTransportConfig{
				Authority: strings.TrimPrefix(origin.URL, "https://"), MockKey: "fixture-messages-upstream",
				TLS: cfg, FirstEvent: time.Second, Idle: time.Second, Connect: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			admission := messages.Admission(messagesAdmission{l})
			status := 200
			if dropAck {
				admission = messagesDropFinishAck{messagesAdmission{l}}
				status = 503
			}
			h := &messages.Handler{Transport: transport, Ledger: admission, EnableNonstream: true}
			var headers atomic.Int64
			g := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h.ServeHTTP(wholeMessageWitness{w, func(int) {
					headers.Add(1)
					var state string
					var consumed sql.NullInt64
					err := l.db.QueryRowContext(context.Background(),
						"SELECT status,consumed FROM requests WHERE id=?", messageRowID).Scan(&state, &consumed)
					if err != nil || state != "settled" || consumed != (sql.NullInt64{Int64: 186, Valid: true}) {
						t.Error("downstream released before the SQLite commit")
					}
				}}, r)
			}))
			t.Cleanup(g.Close)
			raw := strings.Replace(messageRequest, `"stream":true`, `"stream":false`, 1)
			req, err := http.NewRequest(http.MethodPost, g.URL+messagePath, strings.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Api-Key", messageMemberKey)
			req.Header.Set("Content-Type", "application/json")
			client := &http.Client{Timeout: 4 * time.Second}
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			got, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != status || sends.Load() != 1 || headers.Load() != 1 ||
				(!dropAck && string(got) != response) || (dropAck && !strings.Contains(string(got), "ledger_unavailable")) ||
				(dropAck && strings.Contains(string(got), "fixture reply")) {
				t.Fatalf("unexpected HTTP/accounting behavior: HTTP=%d sends=%d headers=%d err=%v", res.StatusCode, sends.Load(), headers.Load(), err)
			}
			row := readMessagesFixtureRow(t, l)
			if row.reserved != 1374 || row.upstream.String != "msg-nonstream" || !row.ttft.Valid ||
				row.credits.Float64 != 185.6 || row.reason.String != "message_stop_usage" {
				t.Fatalf("non-stream evidence missing from SQLite: %+v", row)
			}
			// The same terminal authority cannot debit the finished row again.
			err = (messagesAdmission{l}).FinalizeMessages(context.Background(), messageRowID, messages.Result{
				Status: "released", Reason: "upstream_http_429",
			})
			if err != errMessagesNotInflight || readMessagesFixtureRow(t, l) != row {
				t.Fatal("repeat finish changed the committed row")
			}
		})
	}
}
