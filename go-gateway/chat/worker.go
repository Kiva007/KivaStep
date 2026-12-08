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
	"sync"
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
	wireLine     byte = 11
	wireAudio    byte = 12
	wireProgress byte = 13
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
const productionMessagesStreamHello = "kivastep/step-plan/production/messages_stream/v4"
const productionMessagesNonstreamHello = "kivastep/step-plan/production/messages_nonstream/v5"
const productionTTSHello = "kivastep/step-plan/production/tts/v6"
const productionASRHello = "kivastep/step-plan/production/asr/v7"

type workerOperations struct {
	chatNonstream     string
	messagesStream    string
	messagesNonstream string
	tts               string
	asr               string
	audioChat         string
}

var credentialPattern = regexp.MustCompile(`^[A-Za-z0-9_.+=/-]{20,512}$`)

func serveWorker(conn net.Conn, hello string, transport *chatTransport, fixtureKey string, capabilities ...workerOperations) {
	defer conn.Close()
	var writeMu sync.Mutex
	write := func(k byte, data []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return writeWire(conn, k, data)
	}
	fail := func(reason string) { _ = write(wireFailure, []byte(reason)) }
	version, key, operation := 1, fixtureKey, ""
	var ops workerOperations
	if len(capabilities) == 1 {
		ops = capabilities[0]
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if hello != "" {
		kind, got, err := readWire(conn, 128)
		version = 2
		approved := hello
		switch challenge := string(got); {
		case ops.chatNonstream != "" && challenge == ops.chatNonstream && transport.nonstreamDeadline > 0:
			approved, version, operation = challenge, 3, "chat_nonstream"
		case ops.messagesStream != "" && challenge == ops.messagesStream && transport.messagesEndpoint != "" && transport.step5First > 0:
			approved, version, operation = challenge, 4, "messages_stream"
		case ops.messagesNonstream != "" && challenge == ops.messagesNonstream && transport.messagesEndpoint != "" && transport.nonstreamDeadline > 0:
			approved, version, operation = challenge, 5, "messages_nonstream"
		case ops.tts != "" && challenge == ops.tts && transport.ttsEndpoint != "" && transport.ttsTimeout > 0:
			approved, version, operation = challenge, 6, "tts"
		case ops.asr != "" && challenge == ops.asr && transport.asrEndpoint != "" && transport.asrTimeout > 0:
			approved, version, operation = challenge, 7, "asr"
		case ops.audioChat != "" && challenge == ops.audioChat && transport.nonstreamDeadline > 0:
			approved, version, operation = challenge, 8, "audio_chat"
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
		start.Operation != operation {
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
	messages := version == 4 || version == 5
	tts, asr := version == 6, version == 7
	audioChat := version == 8
	nonstream := version == 3 || version == 5 || audioChat
	modelAllowed := start.Model == "step-5"
	if audioChat {
		// The fixture protocol cannot be used to operate with a real key.
		modelAllowed = start.Model == "stepaudio-2.5-chat" &&
			isSyntheticAudioKey(key)
	} else if tts {
		modelAllowed = start.Model == "stepaudio-2.5-tts" && len(start.Body) <= 64<<10
	} else if messages {
		modelAllowed = modelAllowed || start.Model == "step-3.7-flash"
	} else {
		modelAllowed = modelAllowed || start.Model == "step-5-preview"
	}
	if asr {
		var shape struct {
			Audio struct {
				Input struct {
					Transcription struct {
						Model string `json:"model"`
					} `json:"transcription"`
				} `json:"input"`
			} `json:"audio"`
		}
		if len(start.Body) > maxASRUpload || start.Model != "stepaudio-2.5-asr" ||
			json.Unmarshal(start.Body, &shape) != nil || shape.Audio.Input.Transcription.Model != start.Model {
			fail("go_worker_ipc_failure")
			return
		}
	} else if json.Unmarshal(start.Body, &prepared) != nil || !modelAllowed ||
		start.Model != prepared.Model || prepared.Stream == (nonstream || tts) {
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
			if !tts && !asr {
				_ = conn.SetReadDeadline(time.Now().Add(150 * time.Second))
			}
			k, _, err := readWire(conn, 0)
			if err != nil || k != wireNext || nonstream {
				return
			}
			select {
			case next <- struct{}{}:
			default:
				return
			}
		}
	}()

	if tts {
		serveTTS(ctx, next, transport, start.Body, key, write, fail)
		return
	}
	if asr {
		serveASR(ctx, next, transport, start.Body, key, write, fail)
		return
	}
	var header = struct {
		Status      int    `json:"status"`
		RequestID   string `json:"request_id,omitempty"`
		ContentType string `json:"content_type,omitempty"`
	}{}
	var s *session
	if messages {
		s, err = transport.openMessages(ctx, start.Body, key, !nonstream)
	} else if nonstream {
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
	if messages && !nonstream {
		// Only the base media type matters to Python's get_content_type.
		// Keep its decision in Python; no response payload/event parsing here.
		header.ContentType, _, _ = strings.Cut(s.resp.Header.Get("Content-Type"), ";")
		header.ContentType = strings.TrimSpace(header.ContentType)
		if len(header.ContentType) > 128 {
			header.ContentType = ""
		}
	}
	metadata, _ := json.Marshal(header)
	if header.Status >= 300 {
		// Header block and original body are separate; the original
		// application error bytes need not be valid UTF-8 or JSON.
		var body []byte
		if nonstream {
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
	if nonstream {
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
	if messages {
		if write(wireHeaders, metadata) != nil {
			return
		}
		relayMessagesLines(ctx, next, s, write, fail)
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
