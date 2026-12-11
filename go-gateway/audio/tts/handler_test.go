package tts

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const fakeKey = "fixture-only-stepplan-secret"

var fixtureAudio = []byte{'I', 'D', '3', 4, 0, 0, 0, 0, 0, 0}

type fixtureLedger struct {
	reserveErr, finishErr error
	reserves, finishes int
	last Reservation
	out Outcome
}

func (l *fixtureLedger) Authenticate(_ context.Context, token string) (chat.AdmissionMember, error) {
	if token != "fixture-member" {
		return chat.AdmissionMember{}, chat.Reject{Status: 401, Code: "invalid_member_key"}
	}
	return chat.AdmissionMember{ID: "member", ConcurrencyLimit: 1}, nil
}

func (l *fixtureLedger) ReserveTTS(_ context.Context, req Reservation) (string, error) {
	if l.reserveErr != nil {
		return "", l.reserveErr
	}
	l.reserves++
	l.last = req
	return "fixture-row", nil
}

func (l *fixtureLedger) FinalizeTTS(ctx context.Context, id string, out Outcome) error {
	if ctx.Err() != nil || id != "fixture-row" {
		return errors.New("invalid fixture finalization")
	}
	l.finishes++
	l.out = out
	return l.finishErr
}

type orderedRecorder struct {
	*httptest.ResponseRecorder
	l *fixtureLedger
	t *testing.T
	disconnect bool
}

func (w orderedRecorder) WriteHeader(code int) {
	w.t.Helper()
	if code == http.StatusOK && (w.l.finishes != 1 || w.l.out.Status != "settled") {
		w.t.Fatal("audio headers emitted before settlement")
	}
	w.ResponseRecorder.WriteHeader(code)
}

func (w orderedRecorder) Write(p []byte) (int, error) {
	w.t.Helper()
	if w.disconnect {
		return 0, io.ErrClosedPipe
	}
	if w.Code == http.StatusOK && (w.l.finishes != 1 || w.l.out.Status != "settled") {
		w.t.Fatal("audio emitted before settlement")
	}
	return w.ResponseRecorder.Write(p)
}

func fixtureClient(t *testing.T, handler http.HandlerFunc) (*LocalClient, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPost || r.URL.RequestURI() != StepPlanPath ||
			r.Header.Get("Authorization") != "Bearer "+fakeKey ||
			r.Header.Get("Content-Type") != "application/json" ||
			r.Header.Get("Accept") != "audio/mpeg" {
			t.Error("unexpected upstream route, method, or owned headers")
		}
		raw, err := io.ReadAll(r.Body)
		var p map[string]string
		if err != nil || json.Unmarshal(raw, &p) != nil || p["model"] != Model ||
			p["voice"] != "fixture" || p["language"] != "zh" || p["response_format"] != "mp3" {
			t.Error("unexpected materialized upstream options")
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	client, err := NewLocalClient(srv.URL, roots)
	if err != nil {
		t.Fatal(err)
	}
	return client, &calls
}

func request(input string) *http.Request {
	b, _ := json.Marshal(map[string]string{"model": Model, "input": input, "voice": "fixture"})
	r := httptest.NewRequest("POST", Route, bytes.NewReader(b))
	r.Header.Set("Authorization", "Bearer fixture-member")
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	r.Header.Set("Idempotency-Key", "must-not-forward")
	return r
}

func newHandler(client *LocalClient, ledger *fixtureLedger) *Handler {
	return &Handler{
		Ledger: ledger, Slots: &chat.Slots{}, Client: client,
		LoadKey: func(context.Context) string { return fakeKey },
	}
}

func validAudio(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Idempotency-Key") != "" {
		http.Error(w, "fixture: unexpected forwarded header", 400)
		return
	}
	w.Header().Set("Content-Type", "audio/mpeg")
	w.Header().Set("Content-Length", strconv.Itoa(len(fixtureAudio)))
	_, _ = w.Write(fixtureAudio)
}

func TestTTSFullChargeBeforeAudioAndSlotReleased(t *testing.T) {
	for _, tc := range []struct{ name string; n int; disconnected bool }{
		{"five", 5, false}, {"uncapped", 1000, false}, {"write_error", 5, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, calls := fixtureClient(t, validAudio)
			l := &fixtureLedger{}
			h := newHandler(client, l)
			w := orderedRecorder{httptest.NewRecorder(), l, t, tc.disconnected}
			h.ServeHTTP(w, request(strings.Repeat("中", tc.n)))
			if w.Code != 200 || w.Header().Get("Content-Type") != "audio/mpeg" ||
				w.Header().Get("Cache-Control") != "no-store" ||
				w.Header().Get("Content-Length") != strconv.Itoa(len(fixtureAudio)) {
				t.Fatal("unexpected audio response metadata")
			}
			if !tc.disconnected && !bytes.Equal(w.Body.Bytes(), fixtureAudio) {
				t.Fatal("audio was modified")
			}
			hold := int64(tc.n) * 580
			if l.reserves != 1 || l.finishes != 1 || calls.Load() != 1 ||
				l.last.Hold != hold || l.out.Consumed == nil || *l.out.Consumed != hold ||
				l.out.Chars != tc.n || l.out.Reason != "tts_complete" {
				t.Fatalf("bad reservation or settlement, hold=%d chars=%d status=%s", l.last.Hold, l.out.Chars, l.out.Status)
			}
			release := h.Slots.TryAcquire(chat.AdmissionMember{ID: "member", ConcurrencyLimit: 1})
			if release == nil {
				t.Fatal("slot was not returned")
			}
			release()
		})
	}
}

func TestTTSAdmissionRejectsWithoutReservationOrPOST(t *testing.T) {
	client, calls := fixtureClient(t, validAudio)
	for _, tc := range []struct {
		name, input, code string
		status int
		edit func(*http.Request, *fixtureLedger, *Handler)
	}{
		{"bad_key", "中", "invalid_member_key", 401, func(r *http.Request, _ *fixtureLedger, _ *Handler) { r.Header.Set("Authorization", "Bearer invalid"); r.ContentLength = maxBody+1 }},
		{"large_body", "中", "body_too_large", 413, func(r *http.Request, _ *fixtureLedger, _ *Handler) { r.ContentLength = maxBody+1 }},
		{"short_body", "中", "incomplete_body", 400, func(r *http.Request, _ *fixtureLedger, _ *Handler) { r.ContentLength++ }},
		{"mixed_chars", "中x", "tts_char_class_unverified", 400, nil},
		{"over_chars", strings.Repeat("中",1001), "tts_invalid_input", 400, nil},
		{"key_revoked", "中", "invalid_member_key", 401, func(_ *http.Request, l *fixtureLedger, _ *Handler) { l.reserveErr = chat.Reject{Status:401, Code:"invalid_member_key"} }},
		{"no_budget", "中", "member_budget_exhausted", 429, func(_ *http.Request, l *fixtureLedger, _ *Handler) { l.reserveErr = chat.Reject{Status:429, Code:"member_budget_exhausted"} }},
		{"full_slot", "中", "concurrency_limit_exceeded", 429, func(_ *http.Request, _ *fixtureLedger, h *Handler) { _ = h.Slots.TryAcquire(chat.AdmissionMember{ID:"member",ConcurrencyLimit:1}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := &fixtureLedger{}
			h := newHandler(client,l)
			r := request(tc.input)
			if tc.edit != nil {
				tc.edit(r,l,h)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w,r)
			if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.code) ||
				l.reserves != 0 || l.finishes != 0 || calls.Load() != 0 {
				t.Fatalf("bad rejection: code=%d rows=%d finishes=%d posts=%d", w.Code,l.reserves,l.finishes,calls.Load())
			}
		})
	}
}

func TestTTSUpstreamFailuresAreNotRetriedOrExposed(t *testing.T) {
	for _, tc := range []struct {
		name string
		provider func(http.ResponseWriter,*http.Request)
		key string
		lostACK bool
		wantPosts int32
		status int
		state, reason string
	}{
		{"reject", func(w http.ResponseWriter,_ *http.Request){http.Error(w,fakeKey,429)}, fakeKey,false,1,429,"released","upstream_http_429"},
		{"redirect", func(w http.ResponseWriter,r *http.Request){http.Redirect(w,r,"/must-not-follow",307)},fakeKey,false,1,502,"released","upstream_http_307"},
		{"truncated", func(w http.ResponseWriter,_ *http.Request){w.Header().Set("Content-Type","audio/mpeg"); w.Header().Set("Content-Length","50"); _,_=w.Write(fixtureAudio)},fakeKey,false,1,502,"unknown","tts_incomplete_audio"},
		{"bad_signal", func(w http.ResponseWriter,_ *http.Request){w.Header().Set("Content-Type","audio/mpeg"); _,_=io.WriteString(w,"not audio")},fakeKey,false,1,502,"unknown","tts_invalid_audio"},
		{"oversize", func(w http.ResponseWriter,_ *http.Request){w.Header().Set("Content-Type","audio/mpeg"); w.Header().Set("Content-Length",strconv.Itoa(maxAudio+1)); w.WriteHeader(200)},fakeKey,false,1,502,"unknown","tts_invalid_length"},
		{"missing",validAudio,"",false,0,502,"released","upstream_key_missing"},
		{"malformed",validAudio,"too-short",false,0,502,"released","upstream_key_invalid"},
		{"lost_finish_ack",validAudio,fakeKey,true,1,503,"settled","tts_complete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client,calls := fixtureClient(t,tc.provider)
			l := &fixtureLedger{}
			if tc.lostACK {
				l.finishErr = errors.New("lost ack: " + fakeKey)
			}
			h := newHandler(client,l)
			h.LoadKey = func(context.Context) string {return tc.key}
			w := httptest.NewRecorder()
			h.ServeHTTP(w,request("中文"))
			if w.Code != tc.status || l.out.Status != tc.state || l.out.Reason != tc.reason ||
				calls.Load() != tc.wantPosts || l.reserves != 1 || l.finishes != 1 {
				t.Fatalf("bad terminal path: HTTP=%d state=%s reason=%s sends=%d",w.Code,l.out.Status,l.out.Reason,calls.Load())
			}
			if w.Header().Get("Content-Type") == "audio/mpeg" ||
				strings.Contains(w.Body.String(),fakeKey) || bytes.Contains(w.Body.Bytes(),fixtureAudio) {
				t.Fatal("provider body or credential leaked")
			}
			if tc.state != "settled" && l.out.Consumed != nil {
				t.Fatal("uncertain or explicit rejection was charged")
			}
		})
	}
}

func TestTTSLocalClientCannotUseProductionOrUntrustedTLS(t *testing.T) {
	roots := x509.NewCertPool()
	if _, err := NewLocalClient("https://api.stepfun.com:443", roots); err == nil {
		t.Fatal("nonloopback client unexpectedly allowed")
	}
	if _, err := NewLocalClient("http://127.0.0.1:443", roots); err == nil {
		t.Fatal("plaintext client unexpectedly allowed")
	}
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
		calls.Add(1)
		validAudio(w,r)
	}))
	defer srv.Close()
	client, err := NewLocalClient(srv.URL, roots)
	if err != nil { t.Fatal(err) }
	l := &fixtureLedger{}
	w := httptest.NewRecorder()
	newHandler(client,l).ServeHTTP(w,request("中"))
	if calls.Load() != 0 || w.Code != 502 || l.finishes != 1 || l.out.Status != "unknown" {
		t.Fatal("TLS rejection was not safe")
	}
}
