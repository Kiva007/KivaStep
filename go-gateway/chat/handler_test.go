package chat_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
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

const (
	memberKey   = "fixture-member"
	upstreamKey = "fixture-upstream"
	chatPath    = "/step_plan/v1/chat/completions"
)

type fixture struct {
	t      *testing.T
	mock   *httptest.Server
	server *httptest.Server
	ledger *chat.MemoryLedger
	sends  atomic.Int32
}

func start(t *testing.T, first, idle time.Duration, budget int64, trust bool, mock http.HandlerFunc) *fixture {
	t.Helper()
	f := &fixture{t: t, ledger: chat.NewMemoryLedger(memberKey, budget)}
	f.mock = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.sends.Add(1)
		if r.Method != "POST" || r.URL.Path != chatPath || r.Header.Get("Authorization") != "Bearer "+upstreamKey {
			t.Errorf("unexpected mock ingress: method=%s path=%s", r.Method, r.URL.Path)
			w.WriteHeader(400)
			return
		}
		requestBody, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("failed to drain fixture request: %v", err)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(requestBody))
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(f.mock.Close)

	var roots *tls.Config
	if trust {
		roots = f.mock.Client().Transport.(*http.Transport).TLSClientConfig
	}
	tr, err := chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: strings.TrimPrefix(f.mock.URL, "https://"), MockKey: upstreamKey,
		FirstEvent: first, Idle: idle, Connect: time.Second, TLS: roots,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.server = httptest.NewServer(&chat.Handler{Transport: tr, Ledger: f.ledger, OutputLimits: map[string]int64{"step-5": 64000, "step-5-preview": 64000}})
	t.Cleanup(f.server.Close)
	return f
}

func (f *fixture) post(ctx context.Context, token, body string) *http.Response {
	f.t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.server.URL+chatPath, strings.NewReader(body))
	if err != nil {
		f.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	cl := *f.server.Client()
	cl.Timeout = 5 * time.Second
	resp, err := cl.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	return resp
}

func bodyOf(t *testing.T, r *http.Response, status int) string {
	t.Helper()
	defer r.Body.Close()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != status {
		t.Fatalf("status=%d want=%d body=%s", r.StatusCode, status, body)
	}
	return string(body)
}

func rowOf(t *testing.T, f *fixture, r *http.Response) chat.Result {
	t.Helper()
	id := r.Header.Get("X-Request-Id")
	if id == "" {
		t.Fatal("X-Request-Id missing")
	}
	for stop := time.Now().Add(time.Second); time.Now().Before(stop); time.Sleep(time.Millisecond) {
		row, found := f.ledger.Row(id)
		if found && row.Result != nil {
			if row.Finalizes != 1 {
				t.Fatalf("finalize invocations: %d", row.Finalizes)
			}
			return *row.Result
		}
	}
	t.Fatalf("not finalized: %s", id)
	return chat.Result{}
}

func begin(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("X-Request-Id", "fixture-header-id")
	w.WriteHeader(200)
	w.(http.Flusher).Flush()
}

func frame(w http.ResponseWriter, value string) {
	_, _ = io.WriteString(w, "data: "+value+"\n\n")
	w.(http.Flusher).Flush()
}

func req(model string, usage bool) string {
	opt := ""
	if usage {
		opt = `,"stream_options":{"include_usage":true}`
	}
	return `{"model":"` + model + `","stream":true,"max_completion_tokens":256,"messages":[{"role":"user","content":"synthetic marker"}]` + opt + "}"
}

const (
	text5 = `{"id":"fixture-5","model":"step-5","choices":[{"delta":{"content":"mock-result"}}]}`
	use5  = `{"id":"fixture-5","model":"step-5","choices":[],"usage":{"prompt_tokens":69,"completion_tokens":5,"total_tokens":74,"prompt_tokens_details":{"cached_tokens":30}}}`
	use5b = `{"id":"fixture-5","model":"step-5","choices":[],"usage":{"prompt_tokens":69,"completion_tokens":6,"total_tokens":75,"cached_tokens":30}}`
	zero  = `{"id":"fixture-5","model":"step-5","choices":[],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"cached_tokens":0}}`
)

func TestHTTPChatParity(t *testing.T) {
	for _, usage := range []bool{false, true} {
		name := "hidden"
		if usage {
			name = "visible"
		}
		t.Run(name, func(t *testing.T) {
			f := start(t, time.Second, time.Second, 1_000_000, true, func(w http.ResponseWriter, r *http.Request) {
				var normalized map[string]any
				if err := json.NewDecoder(r.Body).Decode(&normalized); err != nil {
					t.Error(err)
				}
				if normalized["max_tokens"] != float64(256) || normalized["max_completion_tokens"] != nil || normalized["stream_options"].(map[string]any)["include_usage"] != true {
					t.Errorf("limit normalization wrong: %v", normalized["max_tokens"])
				}
				begin(w)
				frame(w, text5)
				frame(w, use5)
				frame(w, "[DONE]")
			})
			resp := f.post(context.Background(), memberKey, req("step-5", usage))
			got := bodyOf(t, resp, 200)
			want := "data: " + text5 + "\n\n"
			if usage {
				want += "data: " + use5 + "\n\n"
			}
			want += "data: [DONE]\n\n"
			if got != want {
				t.Fatalf("stream=%q want=%q", got, want)
			}
			row := rowOf(t, f, resp)
			if row.Status != "settled" || row.Reason != "stream_done_usage" || row.Consumed == nil || *row.Consumed != 394 ||
				!row.SawDone || row.Frames != 3 || row.UsageFrames != 1 || row.UpstreamID != "fixture-5" || f.sends.Load() != 1 {
				t.Fatalf("settlement=%+v", row)
			}
		})
	}
}

func TestTerminalState(t *testing.T) {
	for _, test := range []struct {
		name, model    string
		frames         []string
		status, reason string
		count          int64
	}{
		{"step5-zero-recovers", "step-5", []string{text5, use5, zero, use5b, "[DONE]"}, "settled", "stream_done_usage", 414},
		{"step5-zero-without-cache", "step-5", []string{text5, use5, strings.ReplaceAll(zero, `,"cached_tokens":0`, ""), use5b, "[DONE]"}, "unknown", "usage_conflict", 0},
		{"step5-zero-pending", "step-5", []string{text5, use5, zero, "[DONE]"}, "unknown", "zero_usage_unrecovered", 0},
		{"preview-strict", "step-5-preview", []string{text5, use5, zero, use5b, "[DONE]"}, "unknown", "usage_conflict", 0},
		{"valid-usage-eof-no-done", "step-5", []string{text5, use5}, "unknown", "stream_cut_no_usage", 0},
		{"done-without-usage", "step-5", []string{text5, "[DONE]"}, "unknown", "done_no_usage", 0},
		{"empty", "step-5", nil, "unknown", "no_frames_no_usage", 0},
		{"bad-json", "step-5", []string{text5, "{"}, "unknown", "upstream_bad_response", 0},
		{"cached-missing", "step-5", []string{text5, strings.ReplaceAll(use5, `,"prompt_tokens_details":{"cached_tokens":30}`, ""), "[DONE]"}, "unknown", "done_no_usage", 0},
		{"fractional-exact", "step-3.7-flash", []string{`{"model":"step-3.7-flash","choices":[],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3,"cached_tokens":1}}`, "[DONE]"}, "settled", "stream_done_usage", 10},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := start(t, time.Second, time.Second, 1_000_000, true, func(w http.ResponseWriter, r *http.Request) {
				begin(w)
				for _, value := range test.frames {
					if test.model == "step-5-preview" {
						value = strings.ReplaceAll(value, `"model":"step-5"`, `"model":"step-5-preview"`)
					}
					frame(w, value)
				}
			})
			resp := f.post(context.Background(), memberKey, req(test.model, false))
			data := bodyOf(t, resp, 200)
			row := rowOf(t, f, resp)
			if row.Status != test.status || row.Reason != test.reason ||
				(test.count > 0 && (row.Consumed == nil || *row.Consumed != test.count)) ||
				(test.count == 0 && row.Consumed != nil) || f.sends.Load() != 1 {
				t.Fatalf("settlement=%+v", row)
			}
			if row.SawDone != strings.Contains(data, "data: [DONE]\n\n") {
				t.Fatalf("DONE accounting/delivery mismatch; data=%s row=%+v", data, row)
			}
		})
	}
}

func TestTimeoutScopesOverVerifiedTLS(t *testing.T) {
	for _, test := range []struct {
		name                    string
		mock                    http.HandlerFunc
		status                  int
		reason                  string
		first                   bool
		firstBudget, idleBudget time.Duration
	}{
		{"delayed-header-within-first-budget", func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(110 * time.Millisecond)
			begin(w)
			frame(w, use5)
			frame(w, "[DONE]")
		}, 200, "stream_done_usage", true, 550 * time.Millisecond, 65 * time.Millisecond},
		{"dripped-headers-cannot-refresh-absolute-deadline", func(w http.ResponseWriter, r *http.Request) {
			conn, out, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = out.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nX-Drip: ")
			_ = out.Flush()
			for i := 0; i < 20; i++ {
				time.Sleep(20 * time.Millisecond)
				_ = out.WriteByte('x')
				if out.Flush() != nil {
					return
				}
			}
		}, 502, "upstream_timeout", false, 145 * time.Millisecond, 65 * time.Millisecond},
		{"delayed-header-over-budget", func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}, 502, "upstream_timeout", false, 130 * time.Millisecond, 60 * time.Millisecond},
		{"comment-and-partial-data-not-a-first-event", func(w http.ResponseWriter, r *http.Request) {
			begin(w)
			_, _ = io.WriteString(w, ": comment\n\ndata: "+text5+"\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}, 200, "upstream_timeout", false, 130 * time.Millisecond, 60 * time.Millisecond},
		{"idle-after-first-event", func(w http.ResponseWriter, r *http.Request) {
			begin(w)
			frame(w, text5)
			<-r.Context().Done()
		}, 200, "upstream_timeout", true, 400 * time.Millisecond, 65 * time.Millisecond},
		{"active-stream-outlasts-first-budget", func(w http.ResponseWriter, r *http.Request) {
			begin(w)
			frame(w, text5)
			for i := 0; i < 3; i++ {
				time.Sleep(70 * time.Millisecond)
				frame(w, text5)
			}
			frame(w, use5)
			frame(w, "[DONE]")
		}, 200, "stream_done_usage", true, 170 * time.Millisecond, 165 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := start(t, test.firstBudget, test.idleBudget, 1_000_000, true, test.mock)
			resp := f.post(context.Background(), memberKey, req("step-5", false))
			_ = bodyOf(t, resp, test.status)
			row := rowOf(t, f, resp)
			if row.Reason != test.reason || (row.FirstEventMS != nil) != test.first ||
				(test.status == 502 && row.HeadersMS != nil) || f.sends.Load() != 1 {
				t.Fatalf("settlement=%+v sends=%d", row, f.sends.Load())
			}
		})
	}
}

func TestDownstreamCancelSettlesOnlyKnownUsage(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		name := "implicit-cache"
		if explicit {
			name = "explicit-cache"
		}
		t.Run(name, func(t *testing.T) {
			stopped := make(chan struct{})
			f := start(t, time.Second, time.Second, 1_000_000, true, func(w http.ResponseWriter, r *http.Request) {
				defer close(stopped)
				begin(w)
				value := use5
				if !explicit {
					value = strings.ReplaceAll(value, `,"prompt_tokens_details":{"cached_tokens":30}`, "")
				}
				frame(w, value)
				<-r.Context().Done()
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			resp := f.post(ctx, memberKey, req("step-5", true))
			first, err := bufio.NewReader(resp.Body).ReadBytes('\n')
			if err != nil || !bytes.Contains(first, []byte("prompt_tokens")) {
				t.Fatalf("first frame not delivered: %s (%v)", first, err)
			}
			cancel()
			resp.Body.Close()
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("downstream cancellation did not stop upstream")
			}
			row := rowOf(t, f, resp)
			if row.Reason != "client_disconnect" || row.SawDone ||
				(explicit && (row.Status != "settled" || row.Consumed == nil || *row.Consumed != 394)) ||
				(!explicit && (row.Status != "unknown" || row.Consumed != nil)) || f.sends.Load() != 1 {
				t.Fatalf("settlement=%+v", row)
			}
		})
	}
}

func TestRejectionsAndNoRetries(t *testing.T) {
	for _, test := range []struct {
		name, token, body string
		budget            int64
		status            int
		sends             int32
	}{
		{"bad-member", "bad", req("step-5", false), 1_000_000, 401, 0},
		{"no-member", "", req("step-5", false), 1_000_000, 401, 0},
		{"no-budget", memberKey, req("step-5", false), 1, 429, 0},
		{"unsupported-mode", memberKey, strings.ReplaceAll(req("step-5", false), `"stream":true`, `"stream":false`), 1_000_000, 400, 0},
		{"upstream-500", memberKey, req("step-5", false), 1_000_000, 500, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := start(t, time.Second, time.Second, test.budget, true, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(500)
				_, _ = io.WriteString(w, `{"error":{"message":"fixture"}}`)
			})
			resp := f.post(context.Background(), test.token, test.body)
			_ = bodyOf(t, resp, test.status)
			if f.sends.Load() != test.sends {
				t.Fatalf("upstream POST count=%d want %d", f.sends.Load(), test.sends)
			}
			if test.sends == 0 {
				if _, found := f.ledger.Row("demo-1"); found {
					t.Fatal("rejected request created a ledger row")
				}
			} else if row := rowOf(t, f, resp); row.Status != "released" || row.Reason != "upstream_http_500" || row.Consumed != nil {
				t.Fatalf("settlement=%+v", row)
			}
		})
	}
}

func TestTLSAndRedirectGuard(t *testing.T) {
	t.Run("reject-untrusted-ca", func(t *testing.T) {
		f := start(t, time.Second, time.Second, 1_000_000, false, func(w http.ResponseWriter, r *http.Request) {
			t.Error("unverified TLS connection reached handler")
		})
		resp := f.post(context.Background(), memberKey, req("step-5", false))
		_ = bodyOf(t, resp, 502)
		if row := rowOf(t, f, resp); row.Status != "unknown" || row.Reason != "upstream_unavailable" || f.sends.Load() != 0 {
			t.Fatalf("settlement=%+v sends=%d", row, f.sends.Load())
		}
	})
	t.Run("no-second-post-on-redirect", func(t *testing.T) {
		f := start(t, time.Second, time.Second, 1_000_000, true, func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/v1/chat/completions", http.StatusTemporaryRedirect)
		})
		resp := f.post(context.Background(), memberKey, req("step-5", false))
		_ = bodyOf(t, resp, 502)
		if row := rowOf(t, f, resp); row.Status != "released" || row.Reason != "upstream_http_307" || f.sends.Load() != 1 {
			t.Fatalf("settlement=%+v sends=%d", row, f.sends.Load())
		}
	})
}
