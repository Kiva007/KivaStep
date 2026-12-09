package stateproof

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

var fixtureRPCSeal = bytes.Repeat([]byte{0x45}, 32)

func rpcFixture(t *testing.T, timeout time.Duration) (*stateRPC, string) {
	t.Helper()
	l, dir := fixture(t)
	rpc, err := newStateRPC(l, fixtureRPCSeal, timeout)
	if err != nil {
		t.Fatal(err)
	}
	return rpc, dir
}

func exDial(s *stateRPC) net.Conn {
	a, b := net.Pipe()
	go s.serve(b)
	return a
}

func helloConn(c net.Conn) error {
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	_, err := io.WriteString(c, stateRPCMagic)
	if err != nil {
		return err
	}
	hello := make([]byte, len(stateRPCMagic))
	if _, err = io.ReadFull(c, hello); err != nil {
		return err
	}
	if string(hello) != stateRPCMagic {
		return errStateProtocol
	}
	return nil
}

func rpcTransfer(c net.Conn, op string, fields any) (stateResponse, error) {
	defer c.Close()
	var reply stateResponse
	if err := helloConn(c); err != nil {
		return reply, err
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return reply, err
	}
	wire, err := json.Marshal(stateEnvelope{stateRPCVersion, op, data})
	if err != nil {
		return reply, err
	}
	if err := stateWrite(c, wire); err != nil {
		return reply, err
	}
	raw, err := stateRead(c)
	if err != nil {
		return reply, err
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		return reply, err
	}
	if reply.Version != stateRPCVersion {
		return reply, errStateProtocol
	}
	return reply, nil
}

func rpcCall(t *testing.T, s *stateRPC, op string, fields any) stateResponse {
	t.Helper()
	out, err := rpcTransfer(exDial(s), op, fields)
	if err != nil {
		t.Fatalf("fixture RPC %s failed: %v", op, err)
	}
	return out
}

func rpcExpect(t *testing.T, actual stateResponse, outcome, code string) {
	t.Helper()
	if actual.Outcome != outcome || actual.Code != code {
		t.Fatalf("RPC result %s/%s, wanted %s/%s", actual.Outcome, actual.Code, outcome, code)
	}
	if outcome == "error" && (actual.State != nil || actual.Lease != "" || actual.Member != "") {
		t.Fatal("RPC failure disclosed reservation attributes")
	}
}

func testReq(c, member, token string, hold int64) reserveMessage {
	return reserveMessage{strings.Repeat(c, 32), member, token, "step-5", hold}
}

func TestStateRPCBindingReconciliationAndNoReplay(t *testing.T) {
	s, _ := rpcFixture(t, 2*time.Second)
	a := testReq("1", "member-a", "ksm_fixture_a", 30)
	b := testReq("2", "member-a", "ksm_fixture_b", 26)
	auth := rpcCall(t, s, "auth", map[string]string{"token": a.Token})
	rpcExpect(t, auth, "authenticated", "")
	if auth.Member != a.Member || auth.Lease != "" {
		t.Fatal("auth unexpectedly gave a reservation or wrong owner")
	}
	rpcExpect(t, rpcCall(t, s, "auth", map[string]string{"token": "nonfixture-credential"}), "error", "invalid_member_key")
	notMember := a
	notMember.Member = "member-x"
	rpcExpect(t, rpcCall(t, s, "reserve", notMember), "error", "invalid_member_key")
	rpcExpect(t, rpcCall(t, s, "lookup", a), "error", "not_found")
	gotA := rpcCall(t, s, "reserve", a)
	rpcExpect(t, gotA, "fresh_dispatch", "")
	gotB := rpcCall(t, s, "reserve", b)
	rpcExpect(t, gotB, "fresh_dispatch", "")
	if gotA.Lease == gotB.Lease || len(gotA.Lease) != 43 || len(gotB.Lease) != 43 {
		t.Fatal("invalid binding between ID/Key and capability")
	}
	rpcExpect(t, rpcCall(t, s, "reserve", a), "error", "lookup_required")
	found := rpcCall(t, s, "lookup", a)
	rpcExpect(t, found, "committed_no_dispatch", "")
	if found.State == nil || found.State.Status != "inflight" || found.State.Hold != a.Hold || found.Lease != gotA.Lease {
		t.Fatal("lookup of committed reserve did not return original binding")
	}
	wrongHold := a
	wrongHold.Hold++
	rpcExpect(t, rpcCall(t, s, "lookup", wrongHold), "error", "not_found")
	wrongKey := a
	wrongKey.Token = "ksm_fixture_b"
	rpcExpect(t, rpcCall(t, s, "lookup", wrongKey), "error", "not_found")
	rpcExpect(t, rpcCall(t, s, "reserve", wrongKey), "error", "lookup_required")
	wrongOwner := testReq("1", "member-x", "ksm_fixture_x", 30)
	rpcExpect(t, rpcCall(t, s, "reserve", wrongOwner), "error", "lookup_required")
	rpcExpect(t, rpcCall(t, s, "lookup", wrongOwner), "error", "not_found")
	lease := leaseMessage{a.ID, gotA.Lease}
	rpcExpect(t, rpcCall(t, s, "finish", finishMessage{leaseMessage: leaseMessage{b.ID, gotA.Lease}, Status: "settled", Consumed: pointer(int64(31))}), "error", "reservation_binding_failed")
	rpcExpect(t, rpcCall(t, s, "inspect", leaseMessage{a.ID, gotB.Lease}), "error", "reservation_binding_failed")
	fresh, err := newStateRPC(s.state, bytes.Repeat([]byte{3}, 32), s.timeout)
	if err != nil {
		t.Fatal(err)
	}
	rpcExpect(t, rpcCall(t, fresh, "inspect", lease), "error", "reservation_binding_failed")

	// A principal can lose permission to authenticate or look up this hold.
	// The authority-minted, row-bound lease still permits finishing in-flight.
	admin, err := newAdminProof(s.state, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.keyRevoke(context.Background(), principal{isAdmin: true}, "key-a"); err != nil {
		t.Fatal(err)
	}
	rpcExpect(t, rpcCall(t, s, "lookup", a), "error", "not_found")
	finish := finishMessage{leaseMessage: lease, Status: "settled", Consumed: pointer(int64(31)), Input: pointer(int64(10)),
		Output: pointer(int64(1)), Cached: pointer(int64(0)), Reason: pointer("complete_usage")}
	rpcExpect(t, rpcCall(t, s, "finish", finish), "applied", "")
	finish.Consumed = pointer(int64(70))
	rpcExpect(t, rpcCall(t, s, "finish", finish), "error", "lookup_required")
	rpcExpect(t, rpcCall(t, s, "timing", timingMessage{lease, pointer(int64(0)), nil}), "applied", "")
	rpcExpect(t, rpcCall(t, s, "timing", timingMessage{lease, nil, pointer(int64(9))}), "applied", "")
	rpcExpect(t, rpcCall(t, s, "timing", timingMessage{lease, pointer(int64(23)), pointer(int64(30))}), "error", "lookup_required")
	rpcExpect(t, rpcCall(t, s, "probe", probeMessage{leaseMessage: lease, Delta: pointer(int64(58)), Status: "ok"}), "applied", "")
	rpcExpect(t, rpcCall(t, s, "probe", probeMessage{leaseMessage: lease, Delta: pointer(int64(98)), Status: "ok"}), "error", "lookup_required")
	f := frameMessage{leaseMessage: lease, Frames: pointer([]rpcFrame{{No: 1, Kind: "done", At: 4}}),
		Summary: &rpcSummary{Done: true}}
	rpcExpect(t, rpcCall(t, s, "frames", frameMessage{leaseMessage: lease}), "error", "bad_request")
	many := make([]rpcFrame, stateFrameMax+1)
	rpcExpect(t, rpcCall(t, s, "frames", frameMessage{leaseMessage: lease, Frames: &many, Summary: &rpcSummary{}}),
		"error", "bad_request")
	rpcExpect(t, rpcCall(t, s, "frames", f), "applied", "")
	rpcExpect(t, rpcCall(t, s, "frames", f), "error", "lookup_required")
	got := rpcCall(t, s, "inspect", lease)
	rpcExpect(t, got, "committed_no_dispatch", "")
	if v := got.State; v == nil || v.Status != "settled" || v.Consumed == nil || *v.Consumed != 31 || v.Hold != 30 ||
		v.Inbound == nil || *v.Inbound != 0 || v.Outbound == nil || *v.Outbound != 9 || v.ProbeDelta == nil || *v.ProbeDelta != 58 || !v.HasSummary {
		t.Fatal("replayed writes changed original terminal/evidence values")
	}
	rpcExpect(t, rpcCall(t, s, "manual_release", lease), "error", "bad_request")
	rpcExpect(t, rpcCall(t, s, "query", map[string]string{"sql": "SELECT count(*) FROM requests"}), "error", "bad_request")
}

func TestStateRPCConcurrentReserveOnlyOneDispatch(t *testing.T) {
	s, _ := rpcFixture(t, 2*time.Second)
	m := testReq("3", "member-x", "ksm_fixture_x", 100)
	var wg sync.WaitGroup
	outs := make(chan stateResponse, 12)
	errs := make(chan error, 12)
	for range 12 {
		wg.Go(func() { out, err := rpcTransfer(exDial(s), "reserve", m); outs <- out; errs <- err })
	}
	wg.Wait()
	close(outs)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	for q := range outs {
		if q.Outcome == "fresh_dispatch" {
			n++
			continue
		}
		rpcExpect(t, q, "error", "lookup_required")
	}
	if n != 1 {
		t.Fatalf("fresh dispatch issued %d times", n)
	}
	var rows int
	if err := s.state.db.QueryRowContext(context.Background(), "SELECT count(*) FROM requests WHERE id=?", m.ID).Scan(&rows); err != nil || rows != 1 {
		t.Fatal("duplicate durable reservation")
	}
}

func TestStateRPCRejectsBadFramingBeforeMutation(t *testing.T) {
	s, _ := rpcFixture(t, 140*time.Millisecond)
	valid := `{"version":1,"op":"reserve","body":{"id":"44444444444444444444444444444444","member":"member-x","token":"ksm_fixture_x","model":"step-5","hold":10}}`
	for _, bad := range []string{
		strings.Replace(valid, `"version":1`, `"version":2`, 1),
		strings.Replace(valid, `"hold":10`, `"hold":3,"hold":10`, 1),
		strings.Replace(valid, `"hold":10`, `"hold":10,"state_path":"/not-a-real-db"`, 1),
		strings.Replace(valid, `"hold":10`, `"HOLD":10`, 1),
		valid + `{}`,
		strings.Replace(valid, `"hold":10`, `"hold":null`, 1),
		strings.Replace(valid, `"hold":10`, `"hold":[[[[[[[[[[0]]]]]]]]]]`, 1),
	} {
		c := exDial(s)
		if err := helloConn(c); err != nil {
			t.Fatal(err)
		}
		if err := stateWrite(c, []byte(bad)); err != nil {
			t.Fatal(err)
		}
		raw, err := stateRead(c)
		if err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		var q stateResponse
		_ = json.Unmarshal(raw, &q)
		rpcExpect(t, q, "error", "bad_request")
		if bytes.Contains(raw, []byte("ksm_fixture_x")) {
			t.Fatal("protocol failure leaked Key")
		}
	}
	for _, what := range []string{"wronghello", "oversize", "partial"} {
		c := exDial(s)
		if what == "wronghello" {
			if _, err := c.Write(bytes.Repeat([]byte{'x'}, len(stateRPCMagic))); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := helloConn(c); err != nil {
				t.Fatal(err)
			}
			var n [4]byte
			q := uint32(stateRPCWireMax + 1)
			if what == "partial" {
				q = 100
			}
			binary.BigEndian.PutUint32(n[:], q)
			if _, err := c.Write(n[:]); err != nil {
				t.Fatal(err)
			}
		}
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		_, err := c.Read(make([]byte, 1))
		_ = c.Close()
		if err != io.EOF {
			t.Fatalf("%s did not close before granting capability: %v", what, err)
		}
	}
	var rows int
	if err := s.state.db.QueryRowContext(context.Background(), "SELECT count(*) FROM requests").Scan(&rows); err != nil || rows != 1 {
		t.Fatal("malformed wire created a durable reservation")
	}
}

func crashClient(t *testing.T, dir string) (net.Conn, *exec.Cmd) {
	t.Helper()
	slot := filepath.Join(dir, "listener")
	if err := os.Remove(slot); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestStateRPCCrashFixtureChild$")
	cmd.Env = append(os.Environ(), "KIVASTEP_STATEPROOF_RPC_CRASH="+dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	var address string
	until := time.Now().Add(3 * time.Second)
	for time.Now().Before(until) {
		b, err := os.ReadFile(slot)
		if err == nil && strings.HasPrefix(string(b), "127.0.0.1:") {
			address = string(b)
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if address == "" {
		t.Fatal("child fixture did not start")
	}
	c, err := net.DialTimeout("tcp4", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return c, cmd
}

func expectDroppedReplyAfterCommit(t *testing.T, dir, operation string, body any) {
	t.Helper()
	c, child := crashClient(t, dir)
	if response, err := rpcTransfer(c, operation, body); err == nil || response.Lease != "" {
		t.Fatal("fixture acknowledgement was not dropped")
	}
	wait := child.Wait()
	var exit *exec.ExitError
	if !errors.As(wait, &exit) || exit.ExitCode() != 77 {
		t.Fatalf("child did not exit after committing one mutation: %v", wait)
	}
}

func TestStateRPCLostAckAfterProcessExit(t *testing.T) {
	s, dir := rpcFixture(t, 2*time.Second)
	m := testReq("5", "member-x", "ksm_fixture_x", 100)
	expectDroppedReplyAfterCommit(t, dir, "reserve", m)
	reopened, err := openSynthetic(context.Background(), dir, defaultBusy, s.state.now)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := newStateRPC(reopened, fixtureRPCSeal, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	rpcExpect(t, rpcCall(t, recovered, "reserve", m), "error", "lookup_required")
	lookup := rpcCall(t, recovered, "lookup", m)
	rpcExpect(t, lookup, "committed_no_dispatch", "")
	if lookup.State == nil || lookup.State.Hold != 100 || lookup.State.Status != "inflight" {
		t.Fatal("lost acknowledgement hid a committed hold")
	}
	lease := leaseMessage{m.ID, lookup.Lease}
	rpcExpect(t, rpcCall(t, recovered, "inspect", lease), "committed_no_dispatch", "")
	expected := int64(101)
	terminal := finishMessage{leaseMessage: lease, Status: "settled", Consumed: &expected}
	expectDroppedReplyAfterCommit(t, dir, "finish", terminal)
	known := rpcCall(t, recovered, "inspect", lease)
	rpcExpect(t, known, "committed_no_dispatch", "")
	if known.State == nil || known.State.Consumed == nil || *known.State.Consumed != expected || known.State.Status != "settled" {
		t.Fatal("lost finish acknowledgement hid durable terminal debit")
	}
	terminal.Consumed = pointer(int64(202))
	rpcExpect(t, rpcCall(t, recovered, "finish", terminal), "error", "lookup_required")
	var rows int
	if err = reopened.db.QueryRowContext(context.Background(), "SELECT count(*) FROM requests WHERE id=?", m.ID).Scan(&rows); err != nil || rows != 1 {
		t.Fatal("ambiguity caused another reservation")
	}
}

func TestStateRPCLostReserveAckAfterKeyChange(t *testing.T) {
	for _, change := range []string{"revoke", "rotate"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			s, dir := rpcFixture(t, 2*time.Second)
			m := testReq("b", "member-a", "ksm_fixture_a", 30)
			var baseline int
			if err := s.state.db.QueryRowContext(ctx, "SELECT count(*) FROM requests").Scan(&baseline); err != nil {
				t.Fatal(err)
			}

			// Drop the connection after commit but before the sole dispatch grant
			// can reach the caller.
			client, server := net.Pipe()
			defer client.Close()
			applied := make(chan struct{})
			s.afterApply = func() {
				close(applied)
				_ = server.Close()
			}
			_ = client.SetDeadline(time.Now().Add(3 * time.Second))
			go s.serve(server)
			if _, err := rpcTransfer(client, "reserve", m); !errors.Is(err, io.EOF) {
				t.Fatalf("wanted lost reply after commit, got %v", err)
			}
			select {
			case <-applied:
			default:
				t.Fatal("reply lost before committed reserve")
			}

			reopened, err := openSynthetic(ctx, dir, defaultBusy, s.state.now)
			if err != nil {
				t.Fatal(err)
			}
			checkHold := func() {
				t.Helper()
				var status, member, key string
				var hold int64
				var consumed *int64
				err := reopened.db.QueryRowContext(ctx, "SELECT status,member_id,key_id,reserved,consumed FROM requests WHERE id=?", m.ID).
					Scan(&status, &member, &key, &hold, &consumed)
				if err != nil || status != "inflight" || member != m.Member || key != "key-a" || hold != m.Hold || consumed != nil {
					t.Fatalf("trusted ledger did not retain original in-flight hold: %v", err)
				}
				var total int
				if err := reopened.db.QueryRowContext(ctx, "SELECT count(*) FROM requests").Scan(&total); err != nil || total != baseline+1 {
					t.Fatalf("expected exactly one new reservation, observed %d: %v", total-baseline, err)
				}
			}
			checkHold()

			admin, err := newAdminProof(reopened, bytes.Repeat([]byte{7}, 32))
			if err != nil {
				t.Fatal(err)
			}
			owner := principal{isAdmin: true}
			replacement := m
			replacement.Token = "ksm_fixture_b"
			if change == "rotate" {
				// Reissue an allowlisted fixture token under a fresh Key ID through
				// real rotation, so lookup reaches the row-binding check.
				if err := admin.keyDelete(ctx, owner, "key-b"); err != nil {
					t.Fatal(err)
				}
				admin.generateToken = func() (string, error) { return replacement.Token, nil }
				rotated, err := admin.memberRotate(ctx, owner, m.Member)
				if err != nil || rotated.id == "" || rotated.id == "key-a" || rotated.id == "key-b" {
					t.Fatalf("fixture failed to issue a distinct rotated Key: %v", err)
				}
			} else if err := admin.keyRevoke(ctx, owner, "key-a"); err != nil {
				t.Fatal(err)
			}

			recovered, err := newStateRPC(reopened, fixtureRPCSeal, 2*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			rpcExpect(t, rpcCall(t, recovered, "auth", map[string]string{"token": m.Token}), "error", "invalid_member_key")
			valid := rpcCall(t, recovered, "auth", map[string]string{"token": replacement.Token})
			rpcExpect(t, valid, "authenticated", "")
			if valid.Member != m.Member || valid.Lease != "" || valid.State != nil {
				t.Fatal("replacement credential did not authenticate only as the same member")
			}
			rpcExpect(t, rpcCall(t, recovered, "lookup", m), "error", "not_found")
			rpcExpect(t, rpcCall(t, recovered, "lookup", replacement), "error", "not_found")
			rpcExpect(t, rpcCall(t, recovered, "reserve", m), "error", "invalid_member_key")
			rpcExpect(t, rpcCall(t, recovered, "reserve", replacement), "error", "lookup_required")
			checkHold()
		})
	}
}

func TestStateRPCCrashFixtureChild(t *testing.T) {
	dir := os.Getenv("KIVASTEP_STATEPROOF_RPC_CRASH")
	if dir == "" {
		t.Skip("standalone synthetic child only")
	}
	l, err := openSynthetic(context.Background(), dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil {
		t.Fatal(err)
	}
	s, err := newStateRPC(l, fixtureRPCSeal, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	s.afterApply = func() { os.Exit(77) }
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err = os.WriteFile(filepath.Join(dir, "listener"), []byte(ln.Addr().String()), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	s.serve(c)
	t.Fatal("child never committed reservation")
}

func TestStateRPCPythonClient(t *testing.T) {
	s, _ := rpcFixture(t, 2*time.Second)
	server, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := server.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	result, err := exec.Command("python3", "testdata/rpc_client.py", server.Addr().String()).CombinedOutput()
	if err != nil {
		t.Fatalf("offline Python client: %v %s", err, result)
	}
	server.Close()
	<-done
}
