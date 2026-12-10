package stateproof

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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

const (
	messageMemberKey = "ksm_fixture_b"
	messagePath      = "/step_plan/v1/messages"
	messageRowID     = "synthetic-messages-row"
	messageRequest   = `{"model":"step-5","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]}`
	messageStart     = `event: message_start
data: {"type":"message_start","message":{"type":"message","role":"assistant","model":"step-5","id":"msg-fixture-native","usage":{"input_tokens":12,"output_tokens":0,"cache_read_input_tokens":8,"cache_creation_input_tokens":0}}}

`
	messageDelta = `event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":20,"output_tokens":2}}

`
	messageStop = "event: message_stop\r\ndata: {\"type\":\"message_stop\"}\r\n\r\n"
)

type messagesRow struct {
	member, key, model, status string
	reserved                  int64
	consumed, prompt, output   sql.NullInt64
	cached, cacheCreate, ttft  sql.NullInt64
	credits                   sql.NullFloat64
	upstream, reason, timing  sql.NullString
	probeDelta                sql.NullInt64
}

func readMessagesFixtureRow(t *testing.T, l *ledger) messagesRow {
	t.Helper()
	var row messagesRow
	err := l.db.QueryRowContext(context.Background(), `SELECT
q.member_id, q.key_id, q.model, q.status, q.reserved, q.consumed, q.prompt_tokens, q.completion_tokens,
c.cached_input_tokens, q.cache_creation_tokens, q.ttft_ms, q.credits, q.upstream_request_id, q.settle_reason,
q.timing_json, q.probe_delta FROM requests q
LEFT JOIN request_cache c ON c.request_id=q.id WHERE q.id=?`, messageRowID).Scan(
		&row.member, &row.key, &row.model, &row.status, &row.reserved, &row.consumed, &row.prompt, &row.output,
		&row.cached, &row.cacheCreate, &row.ttft, &row.credits, &row.upstream, &row.reason, &row.timing, &row.probeDelta)
	if err != nil {
		t.Fatalf("synthetic Messages row lookup: %v", err)
	}
	return row
}

func seedMessagesFixture(t *testing.T, budget int64) (*ledger, string) {
	t.Helper()
	l, dir := fixture(t)
	ctx := context.Background()
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE members SET budget=? WHERE id='member-a'", budget); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	l.newID = func() (string, error) { return messageRowID, nil }
	return l, dir
}

func newMessagesTransport(t *testing.T, stream string) (*chat.LocalTransport, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		// Only the fixed Step Plan protocol route and synthetic upstream
		// credential may reach this verified loopback listener.
		if r.Method != http.MethodPost || r.URL.Path != messagePath ||
			r.Header.Get("Authorization") != "Bearer fixture-messages-upstream" || r.Header.Get("X-Api-Key") != "" {
			t.Error("upstream route or credential binding changed")
			w.WriteHeader(400)
			return
		}
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Request-Id", "fixture-transport-identifier")
		_, _ = io.WriteString(w, stream)
	}))
	t.Cleanup(origin.Close)
	cfg := origin.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	if cfg.RootCAs == nil {
		t.Fatal("synthetic Messages TLS root missing")
	}
	cfg.InsecureSkipVerify = false
	transport, err := chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: strings.TrimPrefix(origin.URL, "https://"), MockKey: "fixture-messages-upstream",
		TLS: cfg, FirstEvent: 2 * time.Second, Idle: 2 * time.Second, Connect: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return transport, &calls
}

type messagesTerminalWitness struct {
	http.ResponseWriter
	onStop func()
}

func (w messagesTerminalWitness) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w messagesTerminalWitness) Write(data []byte) (int, error) {
	if strings.HasPrefix(string(data), "event: message_stop") {
		w.onStop()
	}
	return w.ResponseWriter.Write(data)
}

func callMessagesFixture(t *testing.T, g *httptest.Server, token string, status int, required string) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, g.URL+messagePath, strings.NewReader(messageRequest))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Api-Key", token)
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 4 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != status || !strings.Contains(string(body), required) {
		t.Fatalf("unexpected synthetic Messages response: status=%d err=%v body=%q", resp.StatusCode, err, body)
	}
	return string(body)
}

func TestSyntheticMessagesSQLiteSettlesBeforeTerminalAndSurvivesReopen(t *testing.T) {
	l, dir := seedMessagesFixture(t, 1377) // exact hold 1367 + existing member usage 10
	stream := ": fixture keepalive\r\n\r\n" + messageStart + messageDelta + messageStop
	up, sends := newMessagesTransport(t, stream)
	h := &messages.Handler{Transport: up, Ledger: messagesAdmission{l}}
	var terminalCount atomic.Int64
	g := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		h.ServeHTTP(messagesTerminalWitness{w, func() {
			terminalCount.Add(1)
			// Independent SQLite connection inside downstream Write:
			// a cached in-memory result cannot satisfy this witness.
			var state string
			var consumed sql.NullInt64
			err := l.db.QueryRowContext(context.Background(),
				"SELECT status,consumed FROM requests WHERE id=?", messageRowID).Scan(&state, &consumed)
			if err != nil || state != "settled" || consumed != (sql.NullInt64{Int64: 186, Valid: true}) {
				t.Errorf("client terminal preceded visible SQLite commit: %s %+v %v", state, consumed, err)
			}
		}}, req)
	}))
	t.Cleanup(g.Close)
	callMessagesFixture(t, g, "ksm_fixture_invalid", 401, "invalid_member_key")
	callMessagesFixture(t, g, "ksm_fixture_zero", 429, "key_budget_exhausted")
	var n int
	ctx := context.Background()
	if err := l.db.QueryRowContext(ctx, "SELECT count(*) FROM requests").Scan(&n); err != nil || n != 1 || sends.Load() != 0 {
		t.Fatalf("early rejection wrote or dispatched: rows=%d sends=%d err=%v", n, sends.Load(), err)
	}
	if got := callMessagesFixture(t, g, messageMemberKey, 200, messageStop); got != stream {
		t.Fatal("native stream changed over the actual HTTP entrypoint")
	}
	if terminalCount.Load() != 1 || sends.Load() != 1 {
		t.Fatalf("terminal or upstream duplicated: terminal=%d upstream=%d", terminalCount.Load(), sends.Load())
	}
	before := readMessagesFixtureRow(t, l)
	checkCount := func(name string, actual sql.NullInt64, expected int64) {
		t.Helper()
		if !actual.Valid || actual.Int64 != expected {
			t.Errorf("%s = %+v, want %d", name, actual, expected)
		}
	}
	checkCount("consumed", before.consumed, 186)
	checkCount("prompt", before.prompt, 28)
	checkCount("completion", before.output, 2)
	checkCount("cache read", before.cached, 8)
	if before.member != "member-a" || before.key != "key-b" || before.model != "step-5" ||
		before.reserved != 1367 || before.credits != (sql.NullFloat64{Float64: 185.6, Valid: true}) ||
		before.cacheCreate.Valid || before.timing.Valid || before.probeDelta.Valid || !before.ttft.Valid ||
		before.reason.String != "message_stop_usage" || before.upstream.String != "msg-fixture-native" {
		t.Fatalf("incorrect persisted known settlement: %+v", before)
	}
	callMessagesFixture(t, g, messageMemberKey, 429, "member_budget_exhausted")
	if err := l.db.QueryRowContext(ctx, "SELECT count(*) FROM requests").Scan(&n); err != nil || n != 2 || sends.Load() != 1 {
		t.Fatalf("failed budget attempt wrote or dispatched: rows=%d sends=%d err=%v", n, sends.Load(), err)
	}
	reopened, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.recoverSynthetic(ctx); err != nil {
		t.Fatal(err)
	}
	m := messagesAdmission{reopened}
	if err := m.FinalizeMessages(ctx, messageRowID, messages.Result{Status: "released", Reason: "upstream_http_429"}); !errors.Is(err, errMessagesNotInflight) {
		t.Fatalf("duplicate terminal after reopen affected row or failed closed incorrectly: %v", err)
	}
	if after := readMessagesFixtureRow(t, reopened); after != before {
		t.Fatalf("durable accounting changed on reopen/duplicate finish: before=%+v after=%+v", before, after)
	}
}

func TestSyntheticMessagesSQLitePersistsUnknownEvidenceWithoutDebit(t *testing.T) {
	for _, c := range []struct {
		name, stream, reason, diag string
		prompt, output, cache     sql.NullInt64
		creation                   sql.NullInt64
	}{
		{
			name: "positive_cache_creation",
			stream: strings.Replace(messageStart, `"cache_creation_input_tokens":0`, `"cache_creation_input_tokens":3`, 1) +
				messageDelta + messageStop,
			reason: "cache_creation_unpriced",
			prompt: sql.NullInt64{Int64: 28, Valid: true}, output: sql.NullInt64{Int64: 2, Valid: true},
			cache: sql.NullInt64{Int64: 8, Valid: true}, creation: sql.NullInt64{Int64: 3, Valid: true},
		},
		{
			name: "missing_cache_read_counter",
			stream: strings.Replace(messageStart, `,"cache_read_input_tokens":8`, "", 1) + messageDelta + messageStop,
			reason: "cache_creation_unpriced",
			prompt: sql.NullInt64{Int64: 20, Valid: true}, output: sql.NullInt64{Int64: 2, Valid: true},
			creation: sql.NullInt64{Int64: 0, Valid: true},
		},
		{
			name: "complete_frames_without_stop",
			stream: messageStart + messageDelta, reason: "stream_cut_no_usage", diag: "eof_before_stop",
		},
		{
			name: "bad_json_after_start",
			stream: messageStart + "event: message_delta\ndata: bad-private-fixture-json\n\n",
			reason: "upstream_bad_response", diag: "invalid_json",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			l, dir := seedMessagesFixture(t, 200_000)
			up, sends := newMessagesTransport(t, c.stream)
			g := httptest.NewServer(&messages.Handler{Transport: up, Ledger: messagesAdmission{l}})
			t.Cleanup(g.Close)
			out := callMessagesFixture(t, g, messageMemberKey, 200, "event: message_start\n")
			if strings.Contains(out, "bad-private-fixture-json") || sends.Load() != 1 {
				t.Fatal("parser leaked rejected bytes or dispatched more than once")
			}
			row := readMessagesFixtureRow(t, l)
			if row.status != "unknown" || row.reason.String != c.reason || row.prompt != c.prompt ||
				row.output != c.output || row.cached != c.cache || row.cacheCreate != c.creation ||
				row.consumed.Valid || row.credits.Valid || row.probeDelta.Valid || row.reserved != 1367 {
				t.Fatalf("unknown fixture minted a debit or lost evidence: %+v", row)
			}
			if c.diag != "" {
				var d struct {
					Diagnostic messages.Diagnostic `json:"msg_diag"`
				}
				if !row.timing.Valid || json.Unmarshal([]byte(row.timing.String), &d) != nil ||
					d.Diagnostic.Reason == nil || *d.Diagnostic.Reason != c.diag ||
					d.Diagnostic.ParserSawStop || d.Diagnostic.ObserverDone ||
					strings.Contains(row.timing.String, "private-fixture") {
					t.Fatalf("missing or unsafe diagnostic: %+v", row.timing)
				}
			} else if row.timing.Valid {
				t.Fatalf("valid unpriced usage incorrectly diagnosed: %+v", row.timing)
			}
			ctx := context.Background()
			reopened, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
			if err != nil {
				t.Fatal(err)
			}
			if after := readMessagesFixtureRow(t, reopened); after != row {
				t.Fatalf("unknown evidence changed on reopen: before=%+v after=%+v", row, after)
			}
		})
	}
}

type messagesDropFinishAck struct{ messagesAdmission }

func (a messagesDropFinishAck) FinalizeMessages(ctx context.Context, id string, result messages.Result) error {
	if err := a.messagesAdmission.FinalizeMessages(ctx, id, result); err != nil {
		return err
	}
	return errors.New("synthetic post-commit Messages finish acknowledgment loss")
}

func TestSyntheticMessagesSQLiteFinishFailureAndAmbiguousAck(t *testing.T) {
	for _, mode := range []string{"in_transaction_cache_failure", "after_commit_ack_lost"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			l, dir := seedMessagesFixture(t, 200_000)
			up, sends := newMessagesTransport(t, messageStart+messageDelta+messageStop)
			wrapped := messages.Admission(messagesAdmission{l})
			if mode == "in_transaction_cache_failure" {
				tx, err := l.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				_, err = tx.ExecContext(ctx, `CREATE TRIGGER synthetic_messages_break_cache
BEFORE INSERT ON request_cache BEGIN SELECT RAISE(ABORT, 'synthetic cache fault'); END`)
				if err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			} else {
				wrapped = messagesDropFinishAck{messagesAdmission{l}}
			}
			g := httptest.NewServer(&messages.Handler{Transport: up, Ledger: wrapped})
			t.Cleanup(g.Close)
			body := callMessagesFixture(t, g, messageMemberKey, 200, messageDelta)
			if strings.Contains(body, "event: message_stop") || sends.Load() != 1 {
				t.Fatal("terminal leaked before accounting acknowledgment or POST replayed")
			}
			reopened, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
			if err != nil {
				t.Fatal(err)
			}
			if err := reopened.recoverSynthetic(ctx); err != nil {
				t.Fatal(err)
			}
			row := readMessagesFixtureRow(t, reopened)
			if mode == "in_transaction_cache_failure" {
				if row.status != "unknown" || row.consumed.Valid || row.credits.Valid || row.cached.Valid || row.prompt.Valid {
					t.Fatalf("partial financial evidence survived rollback: %+v", row)
				}
			} else if row.status != "settled" || row.consumed != (sql.NullInt64{Int64: 186, Valid: true}) ||
				row.cached != (sql.NullInt64{Int64: 8, Valid: true}) {
				t.Fatalf("lost acknowledgment changed the committed debit: %+v", row)
			}
		})
	}
}
