package chat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"regexp"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	// The wire protocol is versioned in Start. Each byte-length is checked
	// before allocating; names/kinds never originate from an upstream string.
	wireStart    byte = 1
	wireNext     byte = 2
	wireHeaders  byte = 3
	wireData     byte = 4
	wireEnd      byte = 5
	wireFailure  byte = 6
	wireHTTP     byte = 7
	wireHello    byte = 8
	wireHelloAck byte = 9
	wireJSON     byte = 10
	wireStartCap      = maxBody + 64*1024
)

type workerStart struct {
	Version    int             `json:"version"`
	Model      string          `json:"model"`
	Body       json.RawMessage `json:"body"`
	Credential string          `json:"credential,omitempty"`
	Operation  string          `json:"operation,omitempty"`
}

func readWire(r io.Reader, cap int) (byte, []byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(header[1:])
	if n > uint32(cap) {
		return 0, nil, errors.New("oversized IPC message")
	}
	buf := make([]byte, n)
	_, err := io.ReadFull(r, buf)
	return header[0], buf, err
}

func writeWire(w io.Writer, kind byte, data []byte) error {
	msg := make([]byte, 5+len(data))
	msg[0] = kind
	binary.BigEndian.PutUint32(msg[1:5], uint32(len(data)))
	copy(msg[5:], data)
	_, err := io.Copy(w, bytes.NewReader(msg))
	return err
}

func workerFailure(err error) string {
	var timeout net.Error
	switch {
	case errors.Is(err, errUpstreamTimeout), errors.As(err, &timeout) && timeout.Timeout():
		return "upstream_timeout"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	case errors.Is(err, errInvalidSSE), errors.Is(err, errInvalidJSONWire):
		return "upstream_bad_response"
	default:
		return "upstream_unavailable"
	}
}

// ServeDemoWorker accepts one already-admitted Chat SSE request from Python.
// It does not validate membership, quote usage or have a connection to SQLite.
// The phase 1b constructor is still loopback-only TLS; production is gated.
func (t *LocalTransport) ServeDemoWorker(conn net.Conn) {
	serveWorker(conn, "", t.transport, t.key)
}

const productionHello = "kivastep/step-plan/production/chat/v2"
const productionNonstreamHello = "kivastep/step-plan/production/chat_nonstream/v3"

var credentialPattern = regexp.MustCompile(`^[A-Za-z0-9_.+=/-]{20,512}$`)

func serveWorker(conn net.Conn, hello string, transport *chatTransport, fixtureKey string, allowNonstream ...string) {
	defer conn.Close()
	fail := func(reason string) {
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_ = writeWire(conn, wireFailure, []byte(reason))
	}
	version, key := 1, fixtureKey
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if hello != "" {
		kind, got, err := readWire(conn, 128)
		version = 2
		approved := hello
		if len(allowNonstream) == 1 && string(got) == allowNonstream[0] &&
			transport != nil && transport.nonstreamDeadline > 0 {
			approved, version = allowNonstream[0], 3
		}
		if err != nil || kind != wireHello || string(got) != approved {
			fail("go_worker_ipc_failure")
			return
		}
		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if err := writeWire(conn, wireHelloAck, []byte(approved)); err != nil {
			return
		}
	}
	kind, raw, err := readWire(conn, wireStartCap)
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil || kind != wireStart || !utf8.Valid(raw) {
		fail("go_worker_ipc_failure")
		return
	}
	var start workerStart
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	valid := json.Valid(raw) && dec.Decode(&start) == nil && start.Version == version
	clear(raw)
	if !valid || (version == 1 && start.Credential != "") ||
		(version >= 2 && !credentialPattern.MatchString(start.Credential)) ||
		(version < 3 && start.Operation != "") ||
		(version == 3 && start.Operation != "chat_nonstream") {
		fail("go_worker_ipc_failure")
		return
	}
	if version >= 2 {
		key = start.Credential
		start.Credential = ""
	}
	// Explicit Phase 1b cohort keeps legacy Flash timeout differences and
	// unrelated APIs outside this initial integration.
	var prepared struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if json.Unmarshal(start.Body, &prepared) != nil ||
		(start.Model != "step-5" && start.Model != "step-5-preview") ||
		start.Model != prepared.Model || prepared.Stream == (version == 3) {
		fail("go_worker_ipc_failure")
		return
	}
	// Only Python's adapter can decide what is ready to be sent. Reading
	// control messages concurrently lets an IPC close cancel an upstream
	// read *during* TLS/header wait or a blocking body read, not just later.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	next := make(chan struct{}, 1)
	go func() {
		defer cancel()
		for {
			_ = conn.SetReadDeadline(time.Now().Add(150 * time.Second))
			k, _, err := readWire(conn, 0)
			if err != nil || k != wireNext || version == 3 {
				return
			}
			select {
			case next <- struct{}{}:
			default:
				return
			}
		}
	}()

	write := func(k byte, data []byte) error {
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return writeWire(conn, k, data)
	}
	var header = struct {
		Status    int    `json:"status"`
		RequestID string `json:"request_id,omitempty"`
	}{}
	var s *session
	if version == 3 {
		s, err = transport.openNonstream(ctx, start.Body, key)
	} else {
		s, err = transport.open(ctx, start.Body, true, key)
	}
	if err != nil {
		if ctx.Err() == nil {
			fail(workerFailure(err))
		}
		return
	}
	defer s.close()
	header.Status = s.resp.StatusCode
	if got := s.resp.Header.Get("X-Request-Id"); safeID.MatchString(got) && (version < 2 || !strings.Contains(got, key)) {
		header.RequestID = got
	}
	metadata, _ := json.Marshal(header)
	if header.Status >= 300 {
		// Header block and original body are separate; the original
		// application error bytes need not be valid UTF-8 or JSON.
		var body []byte
		if version == 3 {
			// Python releases on an explicit HTTP error; body read
			// failures do not turn a known status into a model debit.
			body, err = io.ReadAll(io.LimitReader(sessionReader{s}, maxReply))
			if err != nil {
				body = nil
			}
		} else {
			body = s.errorBody(maxReply)
		}
		if version >= 2 {
			// Preserve normal upstream error bodies, but do not return an
			// Authorization token if an upstream error happened to echo it.
			body = bytes.ReplaceAll(body, []byte(key), []byte("[redacted]"))
			body = bytes.ReplaceAll(body, []byte(strings.ReplaceAll(key, "/", "\\/")), []byte("[redacted]"))
			if len(body) > maxReply {
				body = body[:maxReply]
			}
		}
		data := append(append(metadata, '\n'), body...)
		_ = write(wireHTTP, data)
		return
	}
	if version == 3 {
		// Headers are private observation data only. Python will not
		// start its public response before validating the whole body
		// and settling according to its existing durable ledger policy.
		if write(wireHeaders, metadata) != nil {
			return
		}
		body, err := s.nonstreamBody(maxReply)
		if err != nil {
			if ctx.Err() == nil {
				fail(workerFailure(err))
			}
			return
		}
		_ = write(wireJSON, body)
		return
	}
	if !s.sse() {
		fail("upstream_bad_response")
		return
	}
	if write(wireHeaders, metadata) != nil {
		return
	}
	reader := newEvents(sessionReader{s})
	first, done := true, false
	for {
		select {
		case <-ctx.Done():
			return
		case <-next:
		}
		if ctx.Err() != nil {
			return
		}
		if done {
			_ = write(wireEnd, nil)
			return
		}
		data, err := reader.next()
		if err != nil {
			if ctx.Err() == nil {
				if err == io.EOF {
					_ = write(wireEnd, nil)
				} else {
					fail(workerFailure(err))
				}
			}
			return
		}
		if first {
			if err := s.firstEvent(); err != nil {
				fail("upstream_timeout")
				return
			}
			first = false
		}
		if write(wireData, data) != nil {
			return
		}
		done = bytes.Equal(data, []byte("[DONE]"))
	}
}
