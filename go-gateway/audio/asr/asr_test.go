package asr

import (
	"bufio"
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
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
	memberKey = "test-local-member-key"
	officialKey = "synthetic-only-fixture-upstream-123"
	deltaWire = "event: transcript.text.delta\ndata: {\"type\":\"transcript.text.delta\",\"delta\":\"foo\"}\n\n"
	doneWire = "event: transcript.text.done\ndata: {\"type\":\"transcript.text.done\",\"text\":\"foo\"}\n\n"
)

func sampleBody(samples int) string {
	return fmt.Sprintf("{\"audio\":{\"data\":\"%s\",\"input\":{\"format\":{\"type\":\"pcm\",\"codec\":\"pcm_s16le\",\"rate\":16000,\"bits\":16,\"channel\":1},\"transcription\":{\"model\":\"%s\"}}}}", base64.StdEncoding.EncodeToString(make([]byte, samples*2)), Model)
}

func TestASRSampleDurationAndStrictPCM(t *testing.T) {
	for _, tc := range []struct{samples int; seconds, credits int64}{
		{111999, 7, 875}, {112000, 7, 875}, {112001, 8, 1000}, {960000, 60, 7500},
	} {
		r, code := makeRequest([]byte(sampleBody(tc.samples)))
		if code != "" || r.samples != int64(tc.samples) || r.seconds != tc.seconds || r.credits != tc.credits ||
			!bytes.Contains(r.wire, []byte("\"language\":\"zh\"")) {
			t.Fatalf("duration mismatch for %d: samples=%d seconds=%d credits=%d code=%s", tc.samples, r.samples, r.seconds, r.credits, code)
		}
	}
	base := sampleBody(1)
	for _, tc := range []struct{old, replacement, want string}{
		{"AAA=", "AAB=", "asr_invalid_audio"}, // reject noncanonical unused padding bits
		{"AAA=", "AA==", "asr_invalid_audio"}, // odd PCM byte count
		{"AAA=", "AA\\nA=", "asr_invalid_audio"},
		{"16000", "16000.0", "asr_format_unsupported"},
		{"pcm_s16le", "pcm_s16be", "asr_format_unsupported"},
		{"\"channel\":1", "\"channel\":true", "asr_format_unsupported"},
		{"\"model\":\"" + Model + "\"", "\"model\":\"" + Model + "\",\"language\":null", "asr_language_unsupported"},
		{Model, "a-different-model", "asr_model_unsupported"},
	} {
		if _, got := makeRequest([]byte(strings.Replace(base, tc.old, tc.replacement, 1))); got != tc.want {
			t.Fatalf("changed %q to %q: got %s want %s", tc.old, tc.replacement, got, tc.want)
		}
	}
	if _, code := makeRequest([]byte(sampleBody(960001))); code != "asr_invalid_audio" {
		t.Fatalf("duration cap accepted: %s", code)
	}
}

type fixtureAdmission struct {
	mu sync.Mutex
	budget int64
	rows []chat.AdmissionRequest
	finals []Result
	order []string
	revoke bool
	ackLost bool
	enterFinish, unblockFinish chan struct{}
}

func (f *fixtureAdmission) Authenticate(_ context.Context, token string) (chat.AdmissionMember, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.order = append(f.order, "authenticate")
	if token != memberKey {
		return chat.AdmissionMember{}, chat.Reject{Status: 401, Code: "invalid_member_key"}
	}
	return chat.AdmissionMember{ID: "synth-member", ConcurrencyLimit: 1}, nil
}
func (f *fixtureAdmission) ReserveASR(_ context.Context, req chat.AdmissionRequest) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.order = append(f.order, "reserve")
	if f.revoke || req.MemberToken != memberKey || req.MemberID != "synth-member" {
		return "", chat.Reject{Status: 401, Code: "invalid_member_key"}
	}
	if f.budget < req.Hold {
		return "", chat.Reject{Status: 429, Code: "out_of_budget"}
	}
	f.rows = append(f.rows, req)
	return "synth-asr", nil
}
func (f *fixtureAdmission) FinalizeASR(ctx context.Context, _ string, r Result) error {
	f.mu.Lock()
	f.finals = append(f.finals, r)
	f.mu.Unlock()
	if f.enterFinish != nil {
		close(f.enterFinish)
		select {
		case <-f.unblockFinish:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.ackLost {
		return errors.New("fixture outcome already committed")
	}
	return ctx.Err()
}
func (f *fixtureAdmission) states() ([]chat.AdmissionRequest, []Result) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]chat.AdmissionRequest(nil), f.rows...), append([]Result(nil), f.finals...)
}

func fixtureClient(t *testing.T, key string, respond func(http.ResponseWriter, *http.Request)) (*Client, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	up := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path != StepPlanPath || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer " + officialKey ||
			r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "text/event-stream" {
			t.Error("unexpected redacted origin request")
			w.WriteHeader(400)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		payload, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Contains(payload, []byte("\"language\":\"zh\"")) {
			t.Error("origin did not receive prepared canonical fixture")
			w.WriteHeader(400)
			return
		}
		respond(w, r)
	}))
	t.Cleanup(up.Close)
	roots := x509.NewCertPool()
	roots.AddCert(up.Certificate())
	c, err := NewLoopbackClient(strings.TrimPrefix(up.URL, "https://"), key, roots)
	if err != nil { t.Fatal(err) }
	return c, &hits
}

func call(t *testing.T, ctx context.Context, url, key, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+Route, strings.NewReader(body))
	if err != nil { t.Fatal(err) }
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 6 * time.Second}).Do(req)
	if err != nil { t.Fatal(err) }
	return resp
}

func TestASRRouteOneDispatchAndTerminalAck(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprint(lost), func(t *testing.T) {
			c, hits := fixtureClient(t, officialKey, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, deltaWire + doneWire + doneWire)
			})
			f := &fixtureAdmission{budget: 1000, ackLost: lost, enterFinish: make(chan struct{}), unblockFinish: make(chan struct{})}
			down := httptest.NewServer(&Handler{Admission: f, Client: c})
			t.Cleanup(down.Close)
			var allow sync.Once
			defer allow.Do(func(){close(f.unblockFinish)})
			resp := call(t, context.Background(), down.URL, memberKey, sampleBody(112001))
			defer resp.Body.Close()
			if resp.StatusCode != 200 { t.Fatalf("status %d", resp.StatusCode) }
			b := bufio.NewReader(resp.Body)
			line := make([]byte, len(deltaWire))
			if _, err := io.ReadFull(b, line); err != nil || string(line) != deltaWire {
				t.Fatalf("delta framing mismatch, err=%v", err)
			}
			select {
			case <-f.enterFinish:
			case <-time.After(2*time.Second): t.Fatal("finish was not entered")
			}
			readBack := make(chan string, 1)
			go func(){ raw, _ := io.ReadAll(b); readBack <- string(raw) }()
			select {
			case <-readBack: t.Fatal("terminal or EOF escaped while finish blocked")
			case <-time.After(50*time.Millisecond):
			}
			allow.Do(func(){close(f.unblockFinish)})
			select {
			case tail := <-readBack:
				want := doneWire
				if lost { want = "" }
				if tail != want { t.Fatal("wrong terminal count or lost ACK leaked terminal") }
			case <-time.After(2*time.Second): t.Fatal("downstream stream did not close")
			}
			rows, finals := f.states()
			if hits.Load() != 1 || len(rows) != 1 || len(finals) != 1 || rows[0].Hold != 1000 || rows[0].Model != Model ||
				finals[0].Status != "settled" || finals[0].Reason != "asr_complete" ||
				finals[0].Samples != 112001 || finals[0].SecondsBilled != 8 ||
				finals[0].Consumed == nil || *finals[0].Consumed != 1000 ||
				finals[0].Credits == nil || *finals[0].Credits != 1000 {
				t.Fatal("dispatch or accounting differs from isolated fixture")
			}
		})
	}
}

func TestASRRouteRejectsAndUncertainOutcomes(t *testing.T) {
	for _, tc := range []struct{
		name, wire, key string
		upStatus, status, hits int
		outcome, reason string
	}{
		{"partial_stop", deltaWire + strings.TrimSuffix(doneWire, "\n"), officialKey, 200, 200, 1, "unknown", "asr_incomplete_stream"},
		{"duplicate_field", "data: {\"type\":\"transcript.text.done\",\"text\":\"foo\",\"text\":\"bar\"}\n\n", officialKey, 200, 200, 1, "unknown", "asr_invalid_event"},
		{"private_error", "data: {\"type\":\"error\",\"message\":\"provider-private-reason\"}\n\n", officialKey, 200, 200, 1, "unknown", "asr_upstream_error"},
		{"bad_key", "", "bad", 200, 502, 0, "released", "upstream_key_invalid"},
		{"missing_key", "", "", 200, 502, 0, "released", "upstream_key_missing"},
		{"429", "provider-private-reason", officialKey, 429, 429, 1, "released", "upstream_http_429"},
		{"redirect", "provider-private-reason", officialKey, 307, 502, 1, "released", "upstream_http_307"},
		{"oversize_line", "data: " + strings.Repeat("x", maxLine) + "\n\n", officialKey, 200, 200, 1, "unknown", "asr_response_too_large"},
	}{
		t.Run(tc.name, func(t *testing.T) {
			c, hits := fixtureClient(t, tc.key, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				if tc.upStatus == 307 { w.Header().Set("Location", "/must-not-call") }
				w.WriteHeader(tc.upStatus)
				_, _ = io.WriteString(w, tc.wire)
			})
			f := &fixtureAdmission{budget: 125}
			down := httptest.NewServer(&Handler{Admission: f, Client: c})
			defer down.Close()
			resp := call(t, context.Background(), down.URL, memberKey, sampleBody(1))
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			rows, finals := f.states()
			if resp.StatusCode != tc.status || hits.Load() != int32(tc.hits) || len(rows) != 1 || len(finals) != 1 ||
				finals[0].Status != tc.outcome || finals[0].Reason != tc.reason || finals[0].Consumed != nil ||
				bytes.Contains(body, []byte(doneType)) || bytes.Contains(body, []byte("provider-private-reason")) {
				t.Fatalf("%s: status=%d hits=%d rows=%d finishes=%+v", tc.name, resp.StatusCode, hits.Load(), len(rows), finals)
			}
		})
	}
}

func TestASRAdmissionAndSharedConcurrencyGate(t *testing.T) {
	c, hits := fixtureClient(t, officialKey, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, doneWire)
	})
	f := &fixtureAdmission{budget: 124}
	slots := &chat.Slots{}
	h := &Handler{Admission: f, Client: c, Slots: slots}
	down := httptest.NewServer(h)
	defer down.Close()
	for _, tc := range []struct{key, body string; status int}{
		{"wrong", "not JSON", 401}, {memberKey, "not JSON", 400}, {memberKey, sampleBody(1), 429},
	}{
		resp := call(t, context.Background(), down.URL, tc.key, tc.body)
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status { t.Fatalf("status=%d want=%d", resp.StatusCode, tc.status) }
	}
	f.mu.Lock()
	f.budget, f.revoke = 125, true
	before := len(f.order)
	f.mu.Unlock()
	release := slots.TryAcquire(chat.AdmissionMember{ID:"synth-member", ConcurrencyLimit:1})
	if release == nil { t.Fatal("slot leaked on failed budget") }
	resp := call(t, context.Background(), down.URL, memberKey, "not JSON")
	resp.Body.Close()
	if resp.StatusCode != 400 { t.Fatal("validated after acquiring slot rather than before") }
	resp = call(t, context.Background(), down.URL, memberKey, sampleBody(1))
	resp.Body.Close()
	if resp.StatusCode != 429 { t.Fatal("shared member slot not applied") }
	f.mu.Lock()
	n := len(f.order)-before
	f.mu.Unlock()
	if n != 2 { t.Fatal("slot rejection incorrectly reserved") }
	release()
	resp = call(t, context.Background(), down.URL, memberKey, sampleBody(1))
	resp.Body.Close()
	if resp.StatusCode != 401 { t.Fatal("reservation failed to enforce revoked Key") }
	rows, finals := f.states()
	if hits.Load() != 0 || len(rows) != 0 || len(finals) != 0 { t.Fatal("reject dispatched or wrote ledger") }
}

func TestASRLoopbackAndTrustBoundaries(t *testing.T) {
	if _, err := NewLoopbackClient("192.0.2.1:443", officialKey, x509.NewCertPool()); err == nil {
		t.Fatal("accepted non-loopback address")
	}
	c, hits := fixtureClient(t, officialKey, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	untrusted, err := NewLoopbackClient(strings.TrimPrefix(strings.TrimSuffix(c.url, StepPlanPath), "https://"), officialKey, x509.NewCertPool())
	if err != nil { t.Fatal(err) }
	req, code := makeRequest([]byte(sampleBody(1)))
	if code != "" { t.Fatal(code) }
	if r, err := untrusted.open(context.Background(), req); err == nil {
		r.Body.Close()
		t.Fatal("untrusted TLS fixture accepted")
	}
	if hits.Load() != 0 { t.Fatal("request reached untrusted server") }
}

func TestASRClientCancellationClosesOriginAndRecordsUnknown(t *testing.T) {
	closed := make(chan struct{})
	unblock := make(chan struct{})
	c, hits := fixtureClient(t, officialKey, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, deltaWire)
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
			close(closed)
		case <-unblock:
		}
	})
	f := &fixtureAdmission{
		budget: 125,
		enterFinish: make(chan struct{}),
		unblockFinish: make(chan struct{}),
	}
	close(f.unblockFinish)
	down := httptest.NewServer(&Handler{Admission: f, Client: c})
	defer func(){close(unblock); down.Close()}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resp := call(t, ctx, down.URL, memberKey, sampleBody(1))
	line := make([]byte, len(deltaWire))
	_, err := io.ReadFull(resp.Body, line)
	cancel()
	resp.Body.Close()
	if err != nil || string(line) != deltaWire {
		t.Fatal("failed to reach initial SSE frame before cancellation")
	}
	select {
	case <-closed:
	case <-time.After(3*time.Second):
		t.Fatal("isolated origin did not observe cancelled ASR connection")
	}
	select {
	case <-f.enterFinish:
	case <-time.After(3*time.Second):
		t.Fatal("cancelled request was not finalized")
	}
	rows, finals := f.states()
	if hits.Load() != 1 || len(rows) != 1 || len(finals) != 1 ||
		finals[0].Status != "unknown" || finals[0].Reason != "client_disconnect" || finals[0].Consumed != nil {
		t.Fatal("client cancel lost evidence, settled, or repeated the request")
	}
}
