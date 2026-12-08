package chat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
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
	wireStartCap      = maxBody + 64*1024
)

type workerStart struct {
	Version int             `json:"version"`
	Model   string          `json:"model"`
	Body    json.RawMessage `json:"body"`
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
	case errors.Is(err, errInvalidSSE):
		return "upstream_bad_response"
	default:
		return "upstream_unavailable"
	}
}

// ServeDemoWorker accepts one already-admitted Chat SSE request from Python.
// It does not validate membership, quote usage or have a connection to SQLite.
// The phase 1b constructor is still loopback-only TLS; production is gated.
func (t *LocalTransport) ServeDemoWorker(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	kind, raw, err := readWire(conn, wireStartCap)
	_ = conn.SetReadDeadline(time.Time{})
	fail := func(reason string) {
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_ = writeWire(conn, wireFailure, []byte(reason))
	}
	if err != nil || kind != wireStart || !utf8.Valid(raw) {
		fail("go_worker_ipc_failure")
		return
	}
	var start workerStart
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if !json.Valid(raw) || dec.Decode(&start) != nil || start.Version != 1 {
		fail("go_worker_ipc_failure")
		return
	}
	// Explicit Phase 1b cohort keeps legacy Flash timeout differences and
	// unrelated APIs outside this initial integration.
	prepared, ok := obj(start.Body)
	if !ok || (start.Model != "step-5" && start.Model != "step-5-preview") ||
		start.Model != stringValue(prepared["model"]) ||
		!bytes.Equal(prepared["stream"], []byte("true")) {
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
			if err != nil || k != wireNext {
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
	s, err := t.open(ctx, start.Body, true)
	if err != nil {
		if ctx.Err() == nil {
			fail(workerFailure(err))
		}
		return
	}
	defer s.close()
	header.Status = s.resp.StatusCode
	if got := s.resp.Header.Get("X-Request-Id"); safeID.MatchString(got) {
		header.RequestID = got
	}
	metadata, _ := json.Marshal(header)
	if header.Status >= 300 {
		// Header block and original body are separate; the original
		// application error bytes need not be valid UTF-8 or JSON.
		body := s.errorBody(maxReply)
		data := append(append(metadata, '\n'), body...)
		_ = write(wireHTTP, data)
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
