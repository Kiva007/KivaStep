package stateproof

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// This is the frozen Python Chat limit (MAX_CHAT_BODY) and the Nginx
// exact-location limit, not a derived value from the candidate Go handler.
const chatWireBodyCap = 16 << 20

type repeatedBadJSON struct{ remaining int }

func (r *repeatedBadJSON) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	n := min(r.remaining, len(p))
	for i := range p[:n] {
		p[i] = 'x'
	}
	r.remaining -= n
	return n, nil
}

func TestChatFramingBeforeBodyReadsAndAfterSlot(t *testing.T) {
	state, admission, h, sends := newChatAdmission(t)
	run := func(t *testing.T, cl int64, enc []string, body *countedChatBody, status int, code string) {
		t.Helper()
		r := httptest.NewRequest("POST", "/v1/chat/completions", body)
		r.Header.Set("Authorization", "Bearer "+preBodyKey)
		r.Header.Set("Content-Type", "application/json")
		r.ContentLength, r.TransferEncoding = cl, enc
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertChatReject(t, w, status, code)
	}

	for _, tc := range []struct {
		name, code string
		cl         int64
		encoding   []string
		status     int
	}{
		{"recognized-transfer-encoding", "transfer_encoding_unsupported", -1, []string{"chunked"}, 400},
		{"zero", "body_required", 0, nil, 400},
		{"unknown", "body_required", -1, nil, 400},
		{"limit-plus-one", "body_too_large", chatWireBodyCap + 1, nil, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &countedChatBody{Reader: strings.NewReader(preBodyJSON)}
			// The slot check comes before framing and uses no app body reads.
			lease := h.Slots.TryAcquire(chat.AdmissionMember{ID: "member-a", ConcurrencyLimit: 1})
			if lease == nil {
				t.Fatal("failed to occupy fixture slot")
			}
			defer lease()
			run(t, tc.cl, tc.encoding, body, 429, "concurrency_limit_exceeded")
			lease()
			run(t, tc.cl, tc.encoding, body, tc.status, tc.code)
			if body.reads != 0 {
				t.Fatalf("framing rejection read body %d times", body.reads)
			}
			after := h.Slots.TryAcquire(chat.AdmissionMember{ID: "member-a", ConcurrencyLimit: 1})
			if after == nil {
				t.Fatal("framing rejection did not release its slot")
			}
			after()
		})
	}

	// A non-network adapter can offer bytes past its declaration. Prove the
	// handler reads exactly the declaration, not a byte more at the cap.
	input := &repeatedBadJSON{remaining: chatWireBodyCap + 1}
	body := &countedChatBody{Reader: input}
	run(t, chatWireBodyCap, nil, body, 400, "invalid_json")
	if input.remaining != 1 || body.reads == 0 {
		t.Fatalf("at-cap handler consumed the wrong bytes; remaining %d", input.remaining)
	}

	short := &countedChatBody{Reader: strings.NewReader("{")}
	run(t, 2, nil, short, 400, "incomplete_body")
	after := h.Slots.TryAcquire(chat.AdmissionMember{ID: "member-a", ConcurrencyLimit: 1})
	if after == nil {
		t.Fatal("incomplete body did not release its slot")
	}
	after()
	if admission.reserves.Load() != 0 {
		t.Fatal("framing tests reached reservation")
	}
	assertNoNewChatHold(t, state, sends)
}

func TestChatHTTP1FramingListener(t *testing.T) {
	state, admission, h, sends := newChatAdmission(t)
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)

	open := func(t *testing.T, framing string) (net.Conn, *bufio.Reader) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", s.Listener.Addr().String(), 3*time.Second)
		mustError(t, err, nil)
		t.Cleanup(func() { _ = conn.Close() })
		mustError(t, conn.SetWriteDeadline(time.Now().Add(5*time.Second)), nil)
		_, err = io.WriteString(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: fixture\r\n"+
			"Authorization: Bearer "+preBodyKey+"\r\nContent-Type: application/json\r\n"+framing+"\r\n")
		mustError(t, err, nil)
		return conn, bufio.NewReader(conn)
	}

	for _, tc := range []struct {
		name, framing, body string
		status              int
		close               bool
	}{
		{"without-length", "", "body_required", 400, false},
		{"zero-length", "Content-Length: 0\r\n", "body_required", 400, false},
		{"chunked", "Transfer-Encoding: chunked\r\n", "transfer_encoding_unsupported", 400, true},
		{"over-cap", "Content-Length: 16777217\r\n", "body_too_large", 413, true},
		// The HTTP parser rejects these before the handler sees them;
		// their wire errors are not the Python application JSON envelope.
		{"invalid-length-parser", "Content-Length: garbage\r\n", "Bad Request", 400, true},
		{"unsupported-encoding-parser", "Transfer-Encoding: gzip\r\n", "Unsupported transfer encoding", 501, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, br := open(t, tc.framing)
			readRejectResponse(t, conn, br, tc.status, tc.body, tc.close)
		})
	}

	t.Run("exact-cap-reaches-decoder", func(t *testing.T) {
		conn, br := open(t, "Content-Length: 16777216\r\n")
		wrote, err := io.Copy(conn, &repeatedBadJSON{remaining: chatWireBodyCap})
		if err != nil || wrote != chatWireBodyCap {
			t.Fatalf("exact-cap write: bytes=%d err=%v", wrote, err)
		}
		readRejectResponse(t, conn, br, 400, "invalid_json", false)
	})
	t.Run("half-close-incomplete", func(t *testing.T) {
		conn, br := open(t, "Content-Length: 2\r\n")
		_, err := io.WriteString(conn, "{")
		mustError(t, err, nil)
		mustError(t, conn.(*net.TCPConn).CloseWrite(), nil)
		// Early EOF closes this connection. Do not assume the wire will
		// also advertise a close header on a post-read failure.
		mustError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)), nil)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
		mustError(t, err, nil)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != 400 || !strings.Contains(string(body), "incomplete_body") {
			t.Fatalf("status %d body %q err %v", resp.StatusCode, body, err)
		}
	})

	lease := h.Slots.TryAcquire(chat.AdmissionMember{ID: "member-a", ConcurrencyLimit: 1})
	if lease == nil || admission.reserves.Load() != 0 {
		t.Fatal("listener framing rejection retained a slot or attempted reservation")
	}
	lease()
	assertNoNewChatHold(t, state, sends)
}
