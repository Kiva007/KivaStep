package stateproof

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

type wireRejectLedger struct{ calls atomic.Int64 }

func (l *wireRejectLedger) Authenticate(context.Context, string) (chat.AdmissionMember, error) {
	return chat.AdmissionMember{ID: "synthetic", ConcurrencyLimit: 1}, nil
}

func (l *wireRejectLedger) Reserve(context.Context, chat.AdmissionRequest) (string, error) {
	l.calls.Add(1)
	return "", errors.New("unexpected reserve on pre-body rejection")
}

func (l *wireRejectLedger) Finalize(context.Context, string, chat.Result) error {
	l.calls.Add(1)
	return errors.New("unexpected finalize on pre-body rejection")
}

func openRejectSocket(t *testing.T, s *httptest.Server, extra string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", s.Listener.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	header := "POST /v1/chat/completions HTTP/1.1\r\nHost: fixture\r\nContent-Length: 2\r\n" + extra + "\r\n"
	if _, err := io.WriteString(conn, header); err != nil {
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

func readRejectResponse(t *testing.T, conn net.Conn, br *bufio.Reader, status int, code string, wantClose bool) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("final status not available: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != status || !strings.Contains(string(body), code) || resp.Close != wantClose {
		t.Fatalf("status=%d close=%t body=%q error=%v", resp.StatusCode, resp.Close, body, err)
	}
}

// This runs a real HTTP/1.1 listener, not just ResponseRecorder. The body
// stays on the client side until told otherwise, independently of app reads.
func TestChatHTTP1PreBodyRejections(t *testing.T) {
	for _, c := range []struct {
		name, headers, code string
		status              int
		sendBody            bool
	}{
		{"missing_key_ordinary_headers_only", "Content-Type: application/json\r\n", "invalid_member_key", 401, false},
		{"missing_key_expect_headers_only", "Content-Type: application/json\r\nExpect: 100-continue\r\n", "invalid_member_key", 401, false},
		{"missing_key_full_body", "Content-Type: application/json\r\n", "invalid_member_key", 401, true},
		{"unsupported_media_headers_only", "Authorization: Bearer synthetic\r\nContent-Type: text/plain\r\n", "expected_json", 415, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ledger := &wireRejectLedger{}
			// No transport is installed; these paths must not reach dispatch.
			s := httptest.NewServer(&chat.Handler{Ledger: ledger})
			t.Cleanup(s.Close)
			conn, br := openRejectSocket(t, s, c.headers)
			if c.sendBody {
				if _, err := io.WriteString(conn, "{}"); err != nil {
					t.Fatal(err)
				}
			}
			readRejectResponse(t, conn, br, c.status, c.code, true)
			if ledger.calls.Load() != 0 {
				t.Fatal("early reject reached the ledger")
			}
		})
	}
}

func TestHTTP1UnreadBodyDrainControl(t *testing.T) {
	started := make(chan struct{}, 1)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		started <- struct{}{}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = fmt.Fprint(w, "synthetic rejection")
	}))
	t.Cleanup(s.Close)
	conn, br := openRejectSocket(t, s, "")
	// Ensure the untouched-body handler was reached before observing delay.
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("server never reached the control handler")
	}
	if err := conn.SetReadDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := br.Peek(1); err == nil {
		t.Fatal("HTTP/1.1 control sent headers before unread small body")
	} else {
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("waiting for final response: %v", err)
		}
	}
	if _, err := io.WriteString(conn, "{}"); err != nil {
		t.Fatal(err)
	}
	readRejectResponse(t, conn, br, 429, "synthetic rejection", false)
}
