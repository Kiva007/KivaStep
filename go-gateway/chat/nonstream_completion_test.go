package chat

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const nonstreamFixtureRequest = `{"model":"step-5","messages":[{"role":"user","content":"synthetic"}],"stream":false}`
const nonstreamFixtureKey = "synthetic/nonstream-only-key"

func newNonstreamFixture(t *testing.T, h http.HandlerFunc) *LocalTransport {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	cfg := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tr, err := NewLocalTransport(LocalTransportConfig{
		Authority: strings.TrimPrefix(srv.URL, "https://"), MockKey: nonstreamFixtureKey,
		FirstEvent: time.Second, Idle: time.Second, Connect: time.Second, TLS: cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func assertNonstreamFixtureRequest(t *testing.T, r *http.Request) {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil || string(body) != nonstreamFixtureRequest ||
		r.Method != http.MethodPost || r.URL.RequestURI() != upstreamChatPath ||
		r.Header.Get("Authorization") != "Bearer "+nonstreamFixtureKey {
		t.Error("request diverged from pinned mock Step Plan endpoint or prepared payload")
	}
}

func TestCompleteChatNonstreamWholeBodyUsage(t *testing.T) {
	const usage = `"usage":{"prompt_tokens":69,"completion_tokens":5,"total_tokens":74,"prompt_tokens_details":{"cached_tokens":30}}`
	const priced = `{"model":"step-5","id":"synthetic-response",` + usage + `}`
	cases := []struct {
		name, raw, disposition, reason, id string
		charged                            bool
	}{
		{"priced", priced, "settled", "complete_usage", "synthetic-response", true},
		{"usage_absent", `{"model":"step-5"}`, "unknown", "complete_no_usage", "synthetic-header", false},
		{"cache_absent", `{"model":"step-5","usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, "unknown", "complete_no_usage", "synthetic-header", false},
		{"unpriced_actual_model", `{"model":"unpriced",` + usage + `}`, "unknown", "complete_no_usage", "synthetic-header", false},
		{"cache_conflict", `{"model":"step-5","usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3,"prompt_tokens_details":{"cached_tokens":1},"cached_tokens":0}}`, "unknown", "usage_conflict", "synthetic-header", false},
		{"bad_total", `{"model":"step-5","usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":5}}`, "unknown", "usage_conflict", "synthetic-header", false},
		{"success_error_event", `{"model":"step-5","id":"ignore-me","error":{},` + usage + `}`, "unknown", "usage_conflict", "synthetic-header", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				assertNonstreamFixtureRequest(t, r)
				w.Header().Set("X-Request-Id", "synthetic-header")
				// Pinned Python _json does not require an upstream MIME type.
				_, _ = io.WriteString(w, tc.raw)
			})
			out, err := tr.CompleteChat(context.Background(), "step-5", []byte(nonstreamFixtureRequest))
			got := out.Result
			if err != nil || out.HTTPStatus != 200 || string(out.Body) != tc.raw || posts.Load() != 1 ||
				got.Status != tc.disposition || got.Reason != tc.reason || got.UpstreamID != tc.id ||
				got.HeadersMS == nil || got.FirstEventMS != nil || got.SawDone || got.Frames != 0 {
				t.Fatalf("unexpected response classification/transport: %+v, %v, posts=%d", got, err, posts.Load())
			}
			if tc.charged {
				if got.Usage == nil || got.Usage.Input != 69 || got.Usage.Output != 5 || got.Usage.Cached == nil ||
					*got.Usage.Cached != 30 || got.CreditHundredths == nil || *got.CreditHundredths != 39400 ||
					got.Consumed == nil || *got.Consumed != 394 {
					t.Fatalf("incorrect flat pricing: %+v", got)
				}
			} else if got.CreditHundredths != nil || got.Consumed != nil {
				t.Fatalf("untrusted result acquired a price: %+v", got)
			}
		})
	}
}

func TestCompleteChatNonstreamRejectsRedirectsAndPreservesHTTPRejection(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusTooManyRequests} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var upstream, redirected atomic.Int32
			tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != upstreamChatPath {
					redirected.Add(1)
					w.WriteHeader(500)
					return
				}
				upstream.Add(1)
				assertNonstreamFixtureRequest(t, r)
				w.Header().Set("Location", "/must-not-follow")
				w.WriteHeader(status)
				_, _ = fmt.Fprintf(w, "error echo %s / %s", nonstreamFixtureKey,
					strings.ReplaceAll(nonstreamFixtureKey, "/", "\\/"))
			})
			out, err := tr.CompleteChat(context.Background(), "step-5", []byte(nonstreamFixtureRequest))
			wantStatus := status
			if status < 400 {
				wantStatus = 502
			}
			if err != nil || out.HTTPStatus != wantStatus || out.Result.Status != "released" ||
				out.Result.Reason != fmt.Sprintf("upstream_http_%d", status) ||
				upstream.Load() != 1 || redirected.Load() != 0 || out.Result.Consumed != nil ||
				string(out.Body) != "error echo [redacted] / [redacted]" {
				t.Fatalf("unexpected rejection/redirect: %+v, status=%d, %v, upstream=%d, redirect=%d",
					out.Result, out.HTTPStatus, err, upstream.Load(), redirected.Load())
			}
		})
	}
}

func TestCompleteChatNonstreamRejectsUntrustedTLSBeforePOST(t *testing.T) {
	var posts atomic.Int32
	tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) { posts.Add(1) })
	tr.transport.tlsConfig = nil // use OS roots, not httptest's test certificate
	out, err := tr.CompleteChat(context.Background(), "step-5", []byte(nonstreamFixtureRequest))
	if err == nil || out.Result.Status != "unknown" || out.Result.Reason != "upstream_unavailable" ||
		out.HTTPStatus != 502 || out.Result.Consumed != nil || posts.Load() != 0 {
		t.Fatalf("bad certificate reached the mock HTTP handler: %+v, %v, posts=%d", out.Result, err, posts.Load())
	}
}

func TestCompleteChatNonstreamDeadlineAcrossHeadersAndBody(t *testing.T) {
	for _, sendHeaders := range []bool{false, true} {
		t.Run(fmt.Sprintf("headers_%t", sendHeaders), func(t *testing.T) {
			var posts atomic.Int32
			tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				assertNonstreamFixtureRequest(t, r)
				if sendHeaders {
					// Both phases individually take less than the budget;
					// resetting the timer at headers would accept this body.
					select {
					case <-time.After(270 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
					select {
					case <-time.After(270 * time.Millisecond):
						_, _ = io.WriteString(w, `{"model":"step-5"}`)
					case <-r.Context().Done():
					}
				} else {
					select {
					case <-r.Context().Done():
					case <-time.After(2 * time.Second):
					}
				}
			})
			out, err := tr.completeChat(context.Background(), "step-5", []byte(nonstreamFixtureRequest), 450*time.Millisecond)
			if err == nil || out.Result.Status != "unknown" ||
				out.Result.Reason != "upstream_timeout" || out.HTTPStatus != 502 || posts.Load() != 1 ||
				(out.Result.HeadersMS != nil) != sendHeaders || out.Result.Consumed != nil || out.Body != nil {
				t.Fatalf("wrong total-budget outcome: %+v, status=%d, err=%v, posts=%d", out.Result, out.HTTPStatus, err, posts.Load())
			}
		})
	}
}

func TestCompleteChatNonstreamHTTPErrorBodyTimeoutStillReleases(t *testing.T) {
	tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) {
		assertNonstreamFixtureRequest(t, r)
		w.WriteHeader(http.StatusForbidden)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	})
	out, err := tr.completeChat(context.Background(), "step-5", []byte(nonstreamFixtureRequest), 450*time.Millisecond)
	if err != nil || out.HTTPStatus != 403 || out.Result.Status != "released" ||
		out.Result.Reason != "upstream_http_403" || !bytes.Contains(out.Body, []byte("upstream_error")) ||
		out.Result.Consumed != nil {
		t.Fatalf("known rejection became uncertain: %+v, status=%d, %v", out.Result, out.HTTPStatus, err)
	}
}

func TestCompleteChatNonstreamIncompleteOrMalformedNeverCharges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		raw    string
		length int
	}{
		{"short_frame", `{"model":"step-5","usage":{"prompt_tokens":0,"completion_tokens":1,"total_tokens":1}}`, 200},
		{"malformed_json", `{"model":"step-5"`, 0},
		{"not_an_object", `[{"model":"step-5"}]`, 0},
		{"bad_utf8", "{\"note\":\"\xff\"}", 0},
		{"oversized_length", `{}`, maxReply + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) {
				assertNonstreamFixtureRequest(t, r)
				if tc.length != 0 {
					w.Header().Set("Content-Length", strconv.Itoa(tc.length))
				}
				_, _ = io.WriteString(w, tc.raw)
			})
			out, err := tr.CompleteChat(context.Background(), "step-5", []byte(nonstreamFixtureRequest))
			if !errors.Is(err, errInvalidJSONWire) || out.Result.Status != "unknown" ||
				out.Result.Reason != "upstream_bad_response" || out.HTTPStatus != 502 ||
				out.Result.Consumed != nil || out.Body != nil {
				t.Fatalf("accepted invalid complete entity: %+v, status=%d, %v", out.Result, out.HTTPStatus, err)
			}
		})
	}
}

func TestCompleteChatNonstreamBadPreparedInputDoesNotDispatch(t *testing.T) {
	var posts atomic.Int32
	tr := newNonstreamFixture(t, func(w http.ResponseWriter, r *http.Request) { posts.Add(1) })
	for _, body := range []string{`{"model":"step-5","stream":true}`, `{"model":"step-3.7-flash"}`, `{"model":"step-5","stream":null}`, `[`} {
		out, err := tr.CompleteChat(context.Background(), "step-5", []byte(body))
		if !errors.Is(err, errInvalidPreparedNonstreamChat) || out.Result.Status != "released" ||
			out.Result.Consumed != nil || posts.Load() != 0 {
			t.Fatalf("bad prepared request reached dispatch: %+v, %v", out.Result, err)
		}
	}
}
