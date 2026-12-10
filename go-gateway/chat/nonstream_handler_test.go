package chat

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const nonstreamRouteToken = "synthetic-route-member"
const nonstreamRouteReply = `{"model":"step-5","id":"nonstream-route-upstream","choices":[{"message":{"content":"synthetic final answer"}}],"usage":{"prompt_tokens":69,"completion_tokens":5,"total_tokens":74,"prompt_tokens_details":{"cached_tokens":30}}}`

type nonstreamRouteLedger struct {
	*MemoryLedger
	finalHook func(context.Context, string, Result) error
	finals    atomic.Int32
}

func (l *nonstreamRouteLedger) Finalize(ctx context.Context, id string, res Result) error {
	l.finals.Add(1)
	if l.finalHook != nil {
		return l.finalHook(ctx, id, res)
	}
	return l.MemoryLedger.Finalize(ctx, id, res)
}

func newNonstreamRoute(t *testing.T, transport *LocalTransport, ledger Admission, enabled bool) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(&Handler{Transport: transport, Ledger: ledger, EnableNonstream: enabled})
	t.Cleanup(s.Close)
	return s
}

func postNonstreamRoute(t *testing.T, s *httptest.Server, token, body string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	t.Cleanup(cancel)
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+upstreamChatPath, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	resp, err := s.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func assertNonstreamRouteResult(t *testing.T, ledger *MemoryLedger, response *http.Response, wantStatus int, wantReason string, wantHold, wantDebit int64) {
	t.Helper()
	row, found := ledger.Row(response.Header.Get("X-Request-Id"))
	if response.StatusCode != wantStatus || !found || row.Result == nil || row.Finalizes != 1 ||
		row.Hold != wantHold || row.Result.Reason != wantReason || row.Result.FirstEventMS != nil ||
		row.Result.SawDone || row.Result.Frames != 0 {
		t.Fatalf("unexpected HTTP/ledger outcome: HTTP=%d, row=%+v, result=%+v", response.StatusCode, row, row.Result)
	}
	if wantDebit >= 0 {
		if row.Result.Status != "settled" || row.Result.Consumed == nil || *row.Result.Consumed != wantDebit ||
			row.Result.TTFTMS == nil || *row.Result.TTFTMS != row.Result.LatencyMS {
			t.Fatalf("incorrect nonstream debit/timing: %+v", row.Result)
		}
	} else if row.Result.Consumed != nil {
		t.Fatalf("uncertain/released row was charged: %+v", row.Result)
	}
}

func TestNonstreamChatRouteRequiresOptInAndRejectsBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		name, token, body, code string
		enabled                 bool
		budget                  int64
		want                    int
	}{
		{"default_sse_only", nonstreamRouteToken, nonstreamFixtureRequest, "nonstream_outside_demo_scope", false, 2000, 400},
		{"invalid_key_before_body", "synthetic-bad-key", "[", "invalid_member_key", true, 2000, 401},
		{"valid_key_malformed_body", nonstreamRouteToken, "[", "invalid_json", true, 2000, 400},
		{"bounded_hold_exceeds_member_budget", nonstreamRouteToken, nonstreamFixtureRequest, "member_budget_exhausted", true, 1, 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) { posts.Add(1) })
			ledger := &nonstreamRouteLedger{MemoryLedger: NewMemoryLedger(nonstreamRouteToken, tc.budget)}
			resp := postNonstreamRoute(t, newNonstreamRoute(t, tr, ledger, tc.enabled), tc.token, tc.body)
			raw, err := io.ReadAll(resp.Body)
			_, found := ledger.Row("demo-1")
			if err != nil || resp.StatusCode != tc.want || !strings.Contains(string(raw), tc.code) ||
				found || posts.Load() != 0 || ledger.finals.Load() != 0 {
				t.Fatalf("reject touched dispatch/ledger: HTTP %d body=%q posts=%d ledger=%t finalized=%d err=%v",
					resp.StatusCode, raw, posts.Load(), found, ledger.finals.Load(), err)
			}
		})
	}
}

func TestNonstreamChatRouteForwardingAndHold(t *testing.T) {
	const request = `{"model":"step-5","max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]`
	for _, tc := range []struct {
		name, extension string
		hold            int64
		explicit        bool
	}{
		{"omitted_stream", "", 1269, false},
		{"explicit_false", `,"stream":false`, 1374, false},
		{"preserve_client_options", `,"stream":false,"stream_options":{"include_usage":false}`, 1661, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				if r.Method != http.MethodPost || r.URL.RequestURI() != upstreamChatPath ||
					r.Header.Get("Authorization") != "Bearer "+nonstreamFixtureKey {
					t.Error("unexpected mock Step Plan request")
				}
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				opts, present := body["stream_options"]
				if present != tc.explicit || (present && string(opts) != `{"include_usage":false}`) {
					t.Errorf("nonstream transport injected/replaced stream_options: %q", opts)
				}
				_, _ = io.WriteString(w, nonstreamRouteReply)
			})
			ledger := &nonstreamRouteLedger{MemoryLedger: NewMemoryLedger(nonstreamRouteToken, tc.hold)}
			resp := postNonstreamRoute(t, newNonstreamRoute(t, tr, ledger, true), nonstreamRouteToken, request+tc.extension+"}")
			answer, err := io.ReadAll(resp.Body)
			if err != nil || string(answer) != nonstreamRouteReply || posts.Load() != 1 || ledger.finals.Load() != 1 {
				t.Fatalf("wrong delivered answer or dispatch count: HTTP %d, err=%v, posts=%d finalized=%d",
					resp.StatusCode, err, posts.Load(), ledger.finals.Load())
			}
			assertNonstreamRouteResult(t, ledger.MemoryLedger, resp, 200, "complete_usage", tc.hold, 394)
		})
	}
}

func TestNonstreamChatRouteBeforeResponseWaitsForFinish(t *testing.T) {
	var posts atomic.Int32
	tr := newNonstreamFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		posts.Add(1)
		_, _ = io.WriteString(w, nonstreamRouteReply)
	})
	started, persist := make(chan struct{}), make(chan struct{})
	var once sync.Once
	allowPersist := func() { once.Do(func() { close(persist) }) }
	ledger := &nonstreamRouteLedger{MemoryLedger: NewMemoryLedger(nonstreamRouteToken, 1000000)}
	ledger.finalHook = func(ctx context.Context, id string, res Result) error {
		close(started)
		select {
		case <-persist:
			return ledger.MemoryLedger.Finalize(ctx, id, res)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s := newNonstreamRoute(t, tr, ledger, true)
	t.Cleanup(allowPersist) // runs before closing s, including on test failure
	client := *s.Client()
	client.Timeout = 4 * time.Second
	req, err := http.NewRequest(http.MethodPost, s.URL+upstreamChatPath, strings.NewReader(nonstreamFixtureRequest))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+nonstreamRouteToken)
	type gotResp struct {
		resp *http.Response
		err  error
	}
	response := make(chan gotResp, 1)
	go func() {
		resp, err := client.Do(req)
		response <- gotResp{resp, err}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("fixture never reached finalization")
	}
	select {
	case got := <-response:
		if got.resp != nil {
			_ = got.resp.Body.Close()
		}
		t.Fatalf("response escaped before the ledger acknowledged terminal status: %v", got.err)
	case <-time.After(150 * time.Millisecond):
	}
	allowPersist()
	select {
	case got := <-response:
		if got.err != nil {
			t.Fatal(got.err)
		}
		defer got.resp.Body.Close()
		body, err := io.ReadAll(got.resp.Body)
		if got.resp.StatusCode != 200 || string(body) != nonstreamRouteReply || err != nil ||
			posts.Load() != 1 || ledger.finals.Load() != 1 {
			t.Fatalf("wrong response after durable finish: %d (posts=%d finishes=%d) %v",
				got.resp.StatusCode, posts.Load(), ledger.finals.Load(), err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("successful terminal result was not written after finalization")
	}
}

func TestNonstreamChatRouteLostFinishACKDoesNotReplySuccessOrReplay(t *testing.T) {
	var posts atomic.Int32
	tr := newNonstreamFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		posts.Add(1)
		_, _ = io.WriteString(w, nonstreamRouteReply)
	})
	ledger := &nonstreamRouteLedger{MemoryLedger: NewMemoryLedger(nonstreamRouteToken, 1000000)}
	ledger.finalHook = func(ctx context.Context, id string, res Result) error {
		if err := ledger.MemoryLedger.Finalize(ctx, id, res); err != nil {
			return err
		}
		return errors.New("synthetic lost finish acknowledgment after ledger commit")
	}
	resp := postNonstreamRoute(t, newNonstreamRoute(t, tr, ledger, true), nonstreamRouteToken, nonstreamFixtureRequest)
	body, err := io.ReadAll(resp.Body)
	if err != nil || !strings.Contains(string(body), "ledger_unavailable") || strings.Contains(string(body), "synthetic final answer") ||
		posts.Load() != 1 || ledger.finals.Load() != 1 {
		t.Fatalf("ambiguous finish leaked success or replayed upstream: HTTP %d, raw=%q, %v, posts=%d finishes=%d",
			resp.StatusCode, body, err, posts.Load(), ledger.finals.Load())
	}
	assertNonstreamRouteResult(t, ledger.MemoryLedger, resp, 503, "complete_usage", maxHold, 394)
}
