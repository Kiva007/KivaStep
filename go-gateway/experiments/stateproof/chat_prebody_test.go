package stateproof

import (
	"context"
	"errors"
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
	preBodyJSON = `{"model":"step-5","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]}`
	preBodyKey  = "ksm_fixture_a"
)

type countedChatBody struct {
	io.Reader
	reads     int
	firstRead func()
}

func (b *countedChatBody) Read(p []byte) (int, error) {
	b.reads++
	if b.reads == 1 && b.firstRead != nil {
		b.firstRead()
	}
	return b.Reader.Read(p)
}

type countedAdmission struct {
	sliceAdmission
	reserves atomic.Int64
}

func (a *countedAdmission) Reserve(ctx context.Context, req chat.AdmissionRequest) (string, error) {
	a.reserves.Add(1)
	return a.sliceAdmission.Reserve(ctx, req)
}

func newChatAdmission(t *testing.T) (*stateRPC, *countedAdmission, *chat.Handler, *atomic.Int64) {
	t.Helper()
	state, _ := rpcFixture(t, 2*time.Second)
	ctx := context.Background()
	tx, err := state.state.db.BeginTx(ctx, nil)
	mustError(t, err, nil)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "UPDATE members SET concurrency_limit=1,budget=40000 WHERE id='member-a'")
	mustError(t, err, nil)
	_, err = tx.ExecContext(ctx, "UPDATE member_keys SET key_budget=NULL WHERE id='key-a'")
	mustError(t, err, nil)
	mustError(t, tx.Commit(), nil)

	var sends atomic.Int64
	mock := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sends.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(mock.Close)
	tlsCfg := mock.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsCfg.InsecureSkipVerify = false
	upstream, err := chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: strings.TrimPrefix(mock.URL, "https://"), MockKey: "synthetic",
		TLS: tlsCfg, FirstEvent: time.Second, Idle: time.Second, Connect: time.Second,
	})
	mustError(t, err, nil)
	admit := &countedAdmission{sliceAdmission: sliceAdmission{state: state}}
	return state, admit, &chat.Handler{Ledger: admit, Slots: &chat.Slots{}, Transport: upstream}, &sends
}

func assertNoNewChatHold(t *testing.T, state *stateRPC, sends *atomic.Int64) {
	t.Helper()
	var rows int
	err := state.state.db.QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM requests WHERE id<>'prior'").Scan(&rows)
	if err != nil || rows != 0 || sends.Load() != 0 {
		t.Fatalf("unexpected state: new rows %d, sends %d, err %v", rows, sends.Load(), err)
	}
}

func serveChatAdmission(h *chat.Handler, token, mediaType string, reader *countedChatBody) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/chat/completions", reader)
	if reader, ok := reader.Reader.(*strings.Reader); ok {
		r.ContentLength = int64(reader.Len())
	} else {
		r.ContentLength = 1 // the synthetic interrupted reader
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", mediaType)
	r = r.WithContext(context.WithValue(r.Context(), sliceContextKey{}, &sliceInvocation{id: strings.Repeat("a", 32)}))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func assertChatReject(t *testing.T, w *httptest.ResponseRecorder, wantStatus int, wantCode string) {
	t.Helper()
	if w.Code != wantStatus || !strings.Contains(w.Body.String(), wantCode) {
		t.Fatalf("status %d body %q; want %d/%s", w.Code, w.Body.String(), wantStatus, wantCode)
	}
}

func TestChatPreBodyAuthAndSharedMemberSlot(t *testing.T) {
	state, admission, handler, sends := newChatAdmission(t)
	bad := &countedChatBody{Reader: strings.NewReader(preBodyJSON)}
	// Bad but well-formed token wins over MIME, before the first read.
	assertChatReject(t, serveChatAdmission(handler, "ksm_fixture_invalid", "text/plain", bad), 401, "invalid_member_key")
	if bad.reads != 0 {
		t.Fatalf("bad Key read body %d times", bad.reads)
	}

	busyBody := &countedChatBody{Reader: strings.NewReader("{")}
	busyBody.firstRead = func() {
		// Body is currently being consumed inside the first request's slot.
		// A different Key for the same member uses the same slot, even
		// through another handler sharing this gateway limiter.
		sibling := &chat.Handler{Ledger: admission, Slots: handler.Slots, Transport: handler.Transport}
		saturated := &countedChatBody{Reader: strings.NewReader(preBodyJSON)}
		assertChatReject(t, serveChatAdmission(sibling, "ksm_fixture_b", "text/plain", saturated), 415, "expected_json")
		assertChatReject(t, serveChatAdmission(sibling, "ksm_fixture_b", "application/json", saturated), 429, "concurrency_limit_exceeded")
		if saturated.reads != 0 {
			t.Fatalf("saturated member read body %d times", saturated.reads)
		}
	}
	assertChatReject(t, serveChatAdmission(handler, preBodyKey, "application/json", busyBody), 400, "invalid_json")
	// Validation failure released the lease, and the next request reads.
	next := &countedChatBody{Reader: strings.NewReader("{")}
	assertChatReject(t, serveChatAdmission(handler, preBodyKey, "application/json", next), 400, "invalid_json")
	if busyBody.reads == 0 || next.reads == 0 || admission.reserves.Load() != 0 {
		t.Fatalf("unexpected body/reserve calls %d/%d/%d", busyBody.reads, next.reads, admission.reserves.Load())
	}
	assertNoNewChatHold(t, state, sends)
}

func TestChatReauthorizesInReserveAfterKeyChangesDuringBody(t *testing.T) {
	for _, rotate := range []bool{false, true} {
		name := "revoke"
		if rotate {
			name = "rotate"
		}
		t.Run(name, func(t *testing.T) {
			state, admission, handler, sends := newChatAdmission(t)
			ctx := context.Background()
			admin, err := newAdminProof(state.state, []byte(strings.Repeat("\x01", 32)))
			mustError(t, err, nil)
			root := principal{isAdmin: true}
			body := &countedChatBody{Reader: strings.NewReader(preBodyJSON)}
			body.firstRead = func() {
				if rotate {
					fixedIDs(admin, "rotate-during-body")
					fixedToken(admin, "ksm_fixture_rotation_replacement")
					_, err := admin.memberRotate(ctx, root, "member-a")
					mustError(t, err, nil)
				} else {
					mustError(t, admin.keyRevoke(ctx, root, "key-a"), nil)
				}
			}
			assertChatReject(t, serveChatAdmission(handler, preBodyKey, "application/json", body), 401, "invalid_member_key")
			if body.reads == 0 || admission.reserves.Load() != 1 {
				t.Fatalf("reserve never checked a post-body credential: reads %d reserves %d", body.reads, admission.reserves.Load())
			}
			assertNoNewChatHold(t, state, sends)
			release := handler.Slots.TryAcquire(chat.AdmissionMember{ID: "member-a", ConcurrencyLimit: 1})
			if release == nil {
				t.Fatal("key rejection leaked a slot")
			}
			release()
		})
	}
}

func TestChatBodyReadFailureReleasesSlot(t *testing.T) {
	state, admission, handler, sends := newChatAdmission(t)
	body := &countedChatBody{Reader: errChatReader{}}
	assertChatReject(t, serveChatAdmission(handler, preBodyKey, "application/json", body), 400, "incomplete_body")
	release := handler.Slots.TryAcquire(chat.AdmissionMember{ID: "member-a", ConcurrencyLimit: 1})
	if release == nil || admission.reserves.Load() != 0 {
		t.Fatal("body read failure leaked a slot or attempted reservation")
	}
	release()
	assertNoNewChatHold(t, state, sends)
}

type errChatReader struct{}

func (errChatReader) Read([]byte) (int, error) { return 0, errors.New("synthetic upload interrupted") }

func TestChatHTTP1ActualBadKeyAndSaturatedMemberBeforeUpload(t *testing.T) {
	state, admission, handler, sends := newChatAdmission(t)
	s := httptest.NewServer(handler)
	t.Cleanup(s.Close)
	lease := handler.Slots.TryAcquire(chat.AdmissionMember{ID: "member-a", ConcurrencyLimit: 1})
	if lease == nil {
		t.Fatal("could not occupy fixture member slot")
	}
	defer lease()
	for _, tc := range []struct {
		name, token, expect, code string
		status                    int
	}{
		{"bad-ordinary", "ksm_fixture_invalid", "", "invalid_member_key", 401},
		{"bad-expect", "ksm_fixture_invalid", "Expect: 100-continue\r\n", "invalid_member_key", 401},
		{"busy-ordinary", preBodyKey, "", "concurrency_limit_exceeded", 429},
		{"busy-expect", preBodyKey, "Expect: 100-continue\r\n", "concurrency_limit_exceeded", 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, br := openRejectSocket(t, s, "Content-Type: application/json\r\nAuthorization: Bearer "+tc.token+"\r\n"+tc.expect)
			readRejectResponse(t, conn, br, tc.status, tc.code, true)
		})
	}
	if admission.reserves.Load() != 0 {
		t.Fatal("early HTTP rejection attempted reservation")
	}
	assertNoNewChatHold(t, state, sends)
}
