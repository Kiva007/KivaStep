package messages

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const (
	fixtureMember = "synthetic-member"
	fixtureToken  = "synthetic-member-token"
	fixtureKey    = "synthetic-upstream-key"
	fixtureID     = "synthetic-request"
	requestBody   = `{"model":"step-5","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]}`
)

type routeLedger struct {
	mu          sync.Mutex
	revoked     bool
	budget      int64
	attempts    int
	reserves    []chat.AdmissionRequest
	finished    []Result
	finalErr    error
	finalNotify chan struct{}
}

func (l *routeLedger) Authenticate(_ context.Context, token string) (chat.AdmissionMember, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.revoked || token != fixtureToken {
		return chat.AdmissionMember{}, chat.Reject{Status: 401, Code: "invalid_member_key"}
	}
	return chat.AdmissionMember{ID: fixtureMember, ConcurrencyLimit: 1}, nil
}

func (l *routeLedger) Reserve(ctx context.Context, req chat.AdmissionRequest) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.attempts++
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if l.revoked || req.MemberID != fixtureMember || req.MemberToken != fixtureToken {
		return "", chat.Reject{Status: 401, Code: "invalid_member_key"}
	}
	if req.Hold > l.budget {
		return "", chat.Reject{Status: 429, Code: "member_budget_exhausted"}
	}
	l.reserves = append(l.reserves, req)
	return fixtureID, nil
}

func (l *routeLedger) FinalizeMessages(ctx context.Context, id string, result Result) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if id != fixtureID {
		return errors.New("wrong synthetic request ID")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l.finished = append(l.finished, result)
	if l.finalNotify != nil {
		select {
		case l.finalNotify <- struct{}{}:
		default:
		}
	}
	return l.finalErr
}

func (l *routeLedger) snapshot() (int, []chat.AdmissionRequest, []Result) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.attempts, append([]chat.AdmissionRequest(nil), l.reserves...), append([]Result(nil), l.finished...)
}

func fixtureTransport(t *testing.T, first time.Duration, onPost http.HandlerFunc) (*chat.LocalTransport, *atomic.Int64) {
	t.Helper()
	var posts atomic.Int64
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/step_plan/v1/messages" ||
			r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer "+fixtureKey ||
			r.Header.Get("X-Api-Key") != "" || r.Header.Get("Anthropic-Version") != "" {
			t.Error("request escaped native Step Plan fixture contract")
			http.Error(w, "synthetic fixture mismatch", 400)
			return
		}
		onPost(w, r)
	}))
	t.Cleanup(upstream.Close)
	cfg := upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	cfg.InsecureSkipVerify = false
	transport, err := chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: strings.TrimPrefix(upstream.URL, "https://"), MockKey: fixtureKey,
		FirstEvent: first, Idle: 2 * time.Second, Connect: 2 * time.Second, TLS: cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	return transport, &posts
}

func authorizedRequest(t *testing.T, target, body string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	r.Header.Set("X-Api-Key", fixtureToken)
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	return r
}

type orderedWriter struct {
	*httptest.ResponseRecorder
	t      *testing.T
	ledger *routeLedger
}

func (w orderedWriter) Write(p []byte) (int, error) {
	if strings.HasPrefix(string(p), "event: message_stop") {
		_, _, finished := w.ledger.snapshot()
		if len(finished) != 1 || finished[0].Status != "settled" || finished[0].Consumed == nil ||
			*finished[0].Consumed != 186 {
			w.t.Error("terminal frame observed before accounting acknowledgment")
		}
	}
	return w.ResponseRecorder.Write(p)
}

func TestMessagesRouteSettlesBeforeForwardingExactTerminal(t *testing.T) {
	const comment = ": keepalive\r\n\r\n"
	fixtureStream := comment + wire("message_start", start) + wire("message_delta", delta) + wire("message_stop", stop)
	tr, posts := fixtureTransport(t, 2*time.Second, func(w http.ResponseWriter, r *http.Request) {
		got, err := io.ReadAll(r.Body)
		if err != nil || string(got) != `{"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}],"model":"step-5","stream":true}` {
			t.Errorf("unexpected canonical Messages fixture wire: %q / %v", got, err)
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("X-Request-Id", "fixture-http-id")
		_, _ = io.WriteString(w, fixtureStream)
	})
	ledger := &routeLedger{budget: 1367}
	h := &Handler{Transport: tr, Ledger: ledger}
	r := authorizedRequest(t, publicPath, requestBody)
	r.Header.Set("Authorization", "Bearer "+fixtureToken)
	r.Header.Set("Anthropic-Version", "2023-06-01")
	rec := httptest.NewRecorder()
	h.ServeHTTP(orderedWriter{rec, t, ledger}, r)
	attempts, holds, results := ledger.snapshot()
	if rec.Code != 200 || rec.Body.String() != fixtureStream || rec.Header().Get("X-Request-Id") != fixtureID ||
		rec.Header().Get("X-Accel-Buffering") != "no" || posts.Load() != 1 || attempts != 1 ||
		len(holds) != 1 || holds[0].Hold != 1367 || len(results) != 1 {
		t.Fatalf("bad end-to-end fixture: HTTP=%d upstream=%d holds=%+v results=%+v", rec.Code, posts.Load(), holds, results)
	}
	result := results[0]
	if result.Reason != "message_stop_usage" || result.UpstreamID != "synthetic-message" ||
		result.CreditHundredths == nil || *result.CreditHundredths != 18560 ||
		result.FirstFrameMS == nil || !result.SawStop || result.Usage == nil ||
		result.Usage.CacheRead != (OptionalCount{8, true}) {
		t.Fatalf("incorrect billing evidence: %+v", result)
	}
}

type countedBody struct {
	io.Reader
	reads int
	first func()
}

func (b *countedBody) Read(buf []byte) (int, error) {
	if b.reads == 0 && b.first != nil {
		b.first()
	}
	b.reads++
	return b.Reader.Read(buf)
}
func (b *countedBody) Close() error { return nil }

func TestMessagesRouteRejectsBeforeReadReserveOrDispatch(t *testing.T) {
	tr, posts := fixtureTransport(t, 2*time.Second, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("rejected request dispatched")
		http.Error(w, "not expected", 500)
	})
	for _, c := range []struct {
		name, body, auth, api, reason string
		held, revoke, noRead         bool
		status, attempts             int
	}{
		{"bad_key", requestBody, "", "wrong", "invalid_member_key", false, false, true, 401, 0},
		{"conflict", requestBody, "Bearer other", fixtureToken, "conflicting_credentials", false, false, true, 400, 0},
		{"nonbearer", requestBody, "Basic other", fixtureToken, "invalid_member_key", false, false, true, 401, 0},
		{"saturated", requestBody, "", fixtureToken, "concurrency_limit_exceeded", true, false, true, 429, 0},
		{"revoked_during_body", requestBody, "", fixtureToken, "invalid_member_key", false, true, false, 401, 1},
		{"native_body_required", "{", "", fixtureToken, "invalid_json", false, false, false, 400, 0},
		{"configured_budget", requestBody, "", fixtureToken, "member_budget_exhausted", false, false, false, 429, 1},
		{"nonstream_slice", strings.Replace(requestBody, `"stream":true`, `"stream":false`, 1), "", fixtureToken, "nonstream_outside_demo_scope", false, false, false, 400, 0},
		{"media_slice", strings.Replace(requestBody, `"fixture only"`, `[{"type":"tool_result","content":[{"type":"image"}]}]`, 1), "", fixtureToken, "media_outside_demo_scope", false, false, false, 400, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			ledger := &routeLedger{budget: 1366}
			var slots chat.Slots
			m := chat.AdmissionMember{ID: fixtureMember, ConcurrencyLimit: 1}
			if c.held {
				release := slots.TryAcquire(m)
				if release == nil {
					t.Fatal("could not prefill synthetic member slot")
				}
				defer release()
			}
			h := &Handler{Transport: tr, Ledger: ledger, Slots: &slots}
			r := authorizedRequest(t, publicPath, c.body)
			r.Header.Set("X-Api-Key", c.api)
			r.Header.Set("Authorization", c.auth)
			b := &countedBody{Reader: strings.NewReader(c.body)}
			if c.revoke {
				b.first = func() { ledger.revoked = true }
			}
			r.Body = b
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			tries, holds, finished := ledger.snapshot()
			if rec.Code != c.status || !strings.Contains(rec.Body.String(), c.reason) ||
				(b.reads == 0) != c.noRead || tries != c.attempts || len(holds) != 0 || len(finished) != 0 {
				t.Fatalf("reject mismatch: HTTP=%d, body=%s, reads=%d, attempts=%d, holds=%+v, finished=%+v", rec.Code, rec.Body.String(), b.reads, tries, holds, finished)
			}
			if !c.held {
				release := slots.TryAcquire(m)
				if release == nil {
					t.Fatal("slot leaked across rejected request")
				}
				release()
			}
		})
	}
	if posts.Load() != 0 {
		t.Fatalf("rejected request dispatched %d upstream POSTs", posts.Load())
	}
}

func TestMessagesRouteHTTPStreamCompletionAndFailures(t *testing.T) {
	for _, c := range []struct {
		name, media, body, state, reason, diag string
		upStatus, clientStatus                int
		wantStop, wantUsage, sinkFails        bool
	}{
		{"complete", "text/event-stream", wire("message_start", start) + wire("message_delta", delta) + wire("message_stop", stop), "settled", "message_stop_usage", "", 200, 200, true, true, false},
		{"no_cache_price", "text/event-stream", wire("message_start", strings.Replace(start, `"cache_creation_input_tokens":0`, `"cache_creation_input_tokens":3`, 1)) + wire("message_delta", delta) + wire("message_stop", stop), "unknown", "cache_creation_unpriced", "", 200, 200, true, true, false},
		{"missing_stop", "text/event-stream", wire("message_start", start) + wire("message_delta", delta), "unknown", "stream_cut_no_usage", "eof_before_stop", 200, 200, false, false, false},
		{"bad_json", "text/event-stream", wire("message_start", start) + wire("message_stop", "{"), "unknown", "upstream_bad_response", "invalid_json", 200, 200, false, false, false},
		{"wrong_type", "application/json", "{}", "unknown", "upstream_bad_response", "", 200, 502, false, false, false},
		{"upstream_error_event", "text/event-stream", wire("error", `{"type":"error"}`), "unknown", "upstream_error_event", "upstream_error_event", 200, 200, false, false, false},
		{"upstream_http_error", "application/json", `{"error":"synthetic"}`, "released", "upstream_http_429", "", 429, 429, false, false, false},
		{"redirect_denied", "application/json", "{}", "released", "upstream_http_307", "", 307, 502, false, false, false},
		{"ambiguous_finish_ack", "text/event-stream", wire("message_start", start) + wire("message_delta", delta) + wire("message_stop", stop), "settled", "message_stop_usage", "", 200, 200, false, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			tr, posts := fixtureTransport(t, 2*time.Second, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", c.media)
				w.Header().Set("Location", "/fixture-must-not-follow")
				w.WriteHeader(c.upStatus)
				_, _ = io.WriteString(w, c.body)
			})
			ledger := &routeLedger{budget: 200_000}
			if c.sinkFails {
				ledger.finalErr = errors.New("synthetic lost finalize acknowledgment")
			}
			g := httptest.NewServer(&Handler{Transport: tr, Ledger: ledger})
			defer g.Close()
			client := &http.Client{Timeout: 3 * time.Second}
			req, err := http.NewRequest(http.MethodPost, g.URL+localPath, strings.NewReader(requestBody))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+fixtureToken)
			req.Header.Set("Content-Type", "application/json")
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			data, err := io.ReadAll(res.Body)
			hasStop := strings.Contains(string(data), "event: message_stop")
			tries, holds, results := ledger.snapshot()
			if err != nil || hasStop != c.wantStop || res.StatusCode != c.clientStatus ||
				res.Header.Get("Location") != "" || tries != 1 || len(holds) != 1 ||
				posts.Load() != 1 || len(results) != 1 {
				t.Fatalf("unexpected result: status=%d stop=%t sends=%d finalizations=%d error=%v",
					res.StatusCode, hasStop, posts.Load(), len(results), err)
			}
			settle := results[0]
			diag := ""
			if settle.Diagnostic != nil {
				diag = diagnosticValue(settle.Diagnostic.Reason)
			}
			if settle.Status != c.state || settle.Reason != c.reason || diag != c.diag ||
				(settle.Usage != nil) != c.wantUsage || (settle.Consumed != nil) != (c.state == "settled") {
				t.Fatalf("unexpected finalization: %+v", settle)
			}
		})
	}
}

func TestMessagesRouteClientCancelAndUpstreamTimeout(t *testing.T) {
	for _, cancelClient := range []bool{false, true} {
		name := "idle_timeout"
		wantReason := "upstream_timeout"
		budget := 200 * time.Millisecond
		if cancelClient {
			name, wantReason, budget = "client_cancel", "client_disconnect", 2*time.Second
		}
		t.Run(name, func(t *testing.T) {
			peerClosed := make(chan error, 1)
			tr, posts := fixtureTransport(t, budget, func(w http.ResponseWriter, r *http.Request) {
				// With Connection: close, net/http skips its keep-alive
				// body drain. Read to EOF ourselves so the origin starts
				// monitoring the socket for an actual peer disconnect.
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Errorf("cannot consume fixture POST: %v", err)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, wire("message_start", start))
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
					peerClosed <- r.Context().Err()
				case <-time.After(4 * time.Second):
					peerClosed <- nil
				}
			})
			ledger := &routeLedger{budget: 200_000, finalNotify: make(chan struct{}, 1)}
			g := httptest.NewServer(&Handler{Transport: tr, Ledger: ledger})
			defer g.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.URL+localPath, strings.NewReader(requestBody))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Api-Key", fixtureToken)
			req.Header.Set("Content-Type", "application/json")
			client := &http.Client{Timeout: 3 * time.Second}
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			prefix := make([]byte, len(wire("message_start", start)))
			if _, err := io.ReadFull(res.Body, prefix); err != nil {
				t.Fatal(err)
			}
			if cancelClient {
				cancel()
			}
			select {
			case <-ledger.finalNotify:
			case <-time.After(4 * time.Second):
				t.Fatal("did not finalize canceled or timed out stream")
			}
			select {
			case err := <-peerClosed:
				if !errors.Is(err, context.Canceled) {
					t.Fatal("upstream fixture did not observe the peer close")
				}
			case <-time.After(4 * time.Second):
				t.Fatal("upstream fixture did not observe the peer close")
			}
			_, _, results := ledger.snapshot()
			if posts.Load() != 1 || len(results) != 1 || results[0].Status != "unknown" ||
				results[0].Reason != wantReason || results[0].Consumed != nil {
				t.Fatalf("wrong cancellation classification: %v", results)
			}
		})
	}
}

func TestMessagesRouteCanonicalHoldDoesNotMutateClientCaps(t *testing.T) {
	raw := strings.Replace(requestBody, `"max_tokens":5,`, "", 1)
	for _, tc := range []struct {
		name, body, wantedWire, unwantedWire string
		cap, hold                           int64
	}{
		{"configured", raw, `"stream":true`, `"max_tokens"`, 7, 1302},
		{"explicit_null", strings.Replace(requestBody, `"max_tokens":5`, `"max_tokens":null`, 1), `"max_tokens":null`, `"stream_options"`, 7, 200000},
		{"flash", strings.Replace(requestBody, "step-5", "step-3.7-flash", 1), `"max_tokens":5`, `"stream_options"`, 7, 296},
		{"fixed_exponent_and_large_integer", strings.TrimSuffix(requestBody, "}") + `,"fixture_num":1e-7,"fixture_int":9007199254740993}`, `"fixture_int":9007199254740993,"fixture_num":1e-07`, `"stream_options"`, 7, 1724},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, rejection := prepareRequest([]byte(tc.body), map[string]int64{model: tc.cap}, false)
			if rejection.Status != 0 || p.hold != tc.hold || !strings.Contains(string(p.body), tc.wantedWire) ||
				strings.Contains(string(p.body), tc.unwantedWire) {
				t.Fatalf("hold or wire mismatch: got %d, %q, %+v", p.hold, p.body, rejection)
			}
		})
	}
}
