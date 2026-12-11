package stateproof

import (
	"context"
	"errors"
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

// This adapter exists only in the synthetic test. The request ID comes from
// fixture context, not a new HTTP idempotency contract or client-controlled ID.
type sliceContextKey struct{}
type sliceInvocation struct{ id, lease string }
type sliceAdmission struct {
	state   *stateRPC
	discard string
}

func (a sliceAdmission) call(op string, payload any, want string) (stateResponse, error) {
	res, err := rpcTransfer(exDial(a.state), op, payload)
	if err != nil {
		return stateResponse{}, err
	}
	if res.Outcome == want && op == a.discard {
		return stateResponse{}, errors.New("synthetic lost reply after applying")
	}
	if res.Outcome == want {
		return res, nil
	}
	switch res.Code {
	case "invalid_member_key":
		return stateResponse{}, chat.Reject{Status: 401, Code: res.Code}
	case "member_budget_exhausted", "key_budget_exhausted":
		return stateResponse{}, chat.Reject{Status: 429, Code: res.Code}
	}
	return stateResponse{}, fmt.Errorf("synthetic state outcome %s/%s", res.Outcome, res.Code)
}

func (a sliceAdmission) Authenticate(ctx context.Context, token string) (chat.AdmissionMember, error) {
	member, limit, err := a.state.state.authenticateAdmission(ctx, token)
	if errors.Is(err, denied) {
		return chat.AdmissionMember{}, chat.Reject{Status: 401, Code: "invalid_member_key"}
	}
	return chat.AdmissionMember{ID: member, ConcurrencyLimit: limit}, err
}

func (a sliceAdmission) Reserve(ctx context.Context, req chat.AdmissionRequest) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	call, ok := ctx.Value(sliceContextKey{}).(*sliceInvocation)
	if !ok {
		return "", errInput
	}
	reserved, err := a.call("reserve", reserveMessage{ID: call.id, Member: req.MemberID, Token: req.MemberToken, Model: req.Model, Hold: req.Hold}, "fresh_dispatch")
	if err != nil {
		return "", err
	} // only a fresh, unambiguous grant may dispatch
	call.lease = reserved.Lease
	return call.id, nil
}

func (a sliceAdmission) Finalize(ctx context.Context, id string, result chat.Result) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	call, ok := ctx.Value(sliceContextKey{}).(*sliceInvocation)
	if !ok || call.id != id || call.lease == "" {
		return errStateBinding
	}
	f := finishMessage{leaseMessage: leaseMessage{ID: id, Lease: call.lease}, Status: result.Status,
		Consumed: result.Consumed, Latency: &result.LatencyMS, TTFT: result.FirstEventMS, Reason: &result.Reason}
	if result.TTFTMS != nil {
		f.TTFT = result.TTFTMS
	}
	if result.UpstreamID != "" {
		f.UpstreamID = &result.UpstreamID
	}
	if result.Usage != nil {
		f.Input, f.Output, f.Cached = &result.Usage.Input, &result.Usage.Output, result.Usage.Cached
	}
	if result.CreditHundredths != nil {
		f.Credits = pointer(float64(*result.CreditHundredths) / 100)
	} // legacy display only
	_, err := a.call("finish", f, "applied")
	return err
}

func TestSyntheticChatTransportStateVertical(t *testing.T) {
	const token = "ksm_fixture_b" // uncapped Key; member budget still applies
	const upstreamKey = "synthetic-upstream-key"
	const path = "/step_plan/v1/chat/completions"
	const valid = `{"model":"step-5","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]}`
	var sends atomic.Int64
	mock := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sends.Add(1)
		if r.Method != "POST" || r.URL.Path != path || r.Header.Get("Authorization") != "Bearer "+upstreamKey {
			t.Error("request did not stay on verified synthetic Step Plan route")
			w.WriteHeader(400)
			return
		}
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"id\":\"fixture-5\",\"model\":\"step-5\",\"choices\":[{\"delta\":{\"content\":\"synthetic result\"}}]}\n\n"+
			"data: {\"id\":\"fixture-5\",\"model\":\"step-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":69,\"completion_tokens\":5,\"total_tokens\":74,\"prompt_tokens_details\":{\"cached_tokens\":30}}}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(mock.Close)
	tlsCfg := mock.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	if tlsCfg.RootCAs == nil {
		t.Fatal("synthetic TLS root missing")
	}
	tlsCfg.InsecureSkipVerify = false
	tr, err := chat.NewLocalTransport(chat.LocalTransportConfig{Authority: strings.TrimPrefix(mock.URL, "https://"),
		MockKey: upstreamKey, TLS: tlsCfg, FirstEvent: time.Second, Idle: time.Second, Connect: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	state, dir := rpcFixture(t, 2*time.Second)
	ctx := context.Background()
	tx, err := state.state.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "UPDATE members SET budget=? WHERE id=?", int64(40000), "member-a"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}

	run := func(s *stateRPC, digit, key, body, drop string, status int, code string) (*sliceInvocation, string) {
		t.Helper()
		call := &sliceInvocation{id: strings.Repeat(digit, 32)}
		req := httptest.NewRequest("POST", path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		req = req.WithContext(context.WithValue(req.Context(), sliceContextKey{}, call))
		w := httptest.NewRecorder()
		(&chat.Handler{Transport: tr, Ledger: sliceAdmission{s, drop}}).ServeHTTP(w, req)
		output := w.Body.String()
		if w.Code != status || !strings.Contains(output, code) {
			t.Fatalf("fixture %s got status=%d body=%q", digit, w.Code, output)
		}
		return call, output
	}
	inspect := func(s *stateRPC, call *sliceInvocation, status string, debit int64) {
		t.Helper()
		out := rpcCall(t, s, "inspect", leaseMessage{ID: call.id, Lease: call.lease})
		if out.State == nil || out.State.Status != status || (debit < 0 && out.State.Consumed != nil) ||
			(debit >= 0 && (out.State.Consumed == nil || *out.State.Consumed != debit)) {
			t.Fatalf("unexpected terminal state: %+v", out.State)
		}
	}
	count := func(s *stateRPC, want int) {
		t.Helper()
		conn, err := s.state.db.connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.close()
		var n int
		if err = conn.sqlQuery(ctx, "SELECT COUNT(*) FROM requests WHERE id <> 'prior'").Scan(&n); err != nil || n != want {
			t.Fatalf("new rows=%d want=%d err=%v", n, want, err)
		}
	}
	run(state, "1", "invalid-fixture", valid, "", 401, "invalid_member_key")
	run(state, "2", token, "{", "", 400, "invalid_json")
	run(state, "3", token, strings.Replace(valid, `"max_tokens":5`, `"max_tokens":1000000`, 1), "", 429, "member_budget_exhausted")
	run(state, "4", "ksm_fixture_zero", valid, "", 429, "key_budget_exhausted")
	if sends.Load() != 0 {
		t.Fatalf("rejects dispatched %d calls", sends.Load())
	}
	count(state, 0)

	ok, _ := run(state, "5", token, valid, "", 200, "data: [DONE]")
	inspect(state, ok, "settled", 394)
	run(state, "5", token, valid, "", 503, "ledger_unavailable")
	_, _ = run(state, "6", token, valid, "reserve", 503, "ledger_unavailable")
	run(state, "6", token, valid, "", 503, "ledger_unavailable")
	if sends.Load() != 1 {
		t.Fatalf("reserve reply loss or duplicate re-dispatched: %d", sends.Load())
	}
	finish, body := run(state, "7", token, valid, "finish", 200, "synthetic result")
	if strings.Contains(body, "data: [DONE]") {
		t.Fatal("terminal marker leaked after ambiguous finish")
	}
	inspect(state, finish, "settled", 394)
	run(state, "7", token, valid, "", 503, "ledger_unavailable")
	count(state, 3)

	reopened, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil {
		t.Fatal(err)
	}
	if err = reopened.recoverSynthetic(ctx); err != nil {
		t.Fatal(err)
	}
	restarted, err := newStateRPC(reopened, fixtureRPCSeal, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"5", "6", "7"} {
		run(restarted, id, token, valid, "", 503, "ledger_unavailable")
	}
	inspect(restarted, ok, "settled", 394)
	inspect(restarted, finish, "settled", 394)
	conn, err := reopened.db.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	var lostStatus string
	var nilDebit bool
	if err = conn.sqlQuery(ctx, "SELECT status, consumed IS NULL FROM requests WHERE id=?", strings.Repeat("6", 32)).Scan(&lostStatus, &nilDebit); err != nil || lostStatus != "unknown" || !nilDebit {
		t.Fatalf("lost reservation recovery: %s nilDebit=%v err=%v", lostStatus, nilDebit, err)
	}
	count(restarted, 3)
	if sends.Load() != 2 {
		t.Fatalf("want exactly two fixture POSTs total, got %d", sends.Load())
	}
}
