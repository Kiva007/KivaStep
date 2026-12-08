package chat

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"time"
)

const maxTTSOutput = 8 << 20

type idleAudioConn struct {
	net.Conn
	idle       time.Duration
	writeUntil time.Time
}

func (c *idleAudioConn) Read(b []byte) (int, error) {
	if err := c.Conn.SetReadDeadline(time.Now().Add(c.idle)); err != nil {
		return 0, err
	}
	return c.Conn.Read(b)
}

func (c *idleAudioConn) Write(b []byte) (int, error) {
	deadline := c.writeUntil
	if deadline.IsZero() {
		deadline = time.Now().Add(c.idle)
	}
	if err := c.Conn.SetWriteDeadline(deadline); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

type ttsHead struct {
	Status        int     `json:"status"`
	ContentType   string  `json:"content_type,omitempty"`
	ContentLength *string `json:"content_length,omitempty"`
}

type ttsReply struct {
	head          ttsHead
	body          io.ReadCloser
	contentLength int64
	framing       error
	conn          net.Conn
	stop          func() bool
}

func (r *ttsReply) close() {
	_ = r.conn.Close()
	r.stop()
	if r.body != nil {
		_ = r.body.Close()
	}
}

func boundedTTSHead(r *bufio.Reader) ([]byte, error) {
	// A bounded header observation preserves original length metadata
	// even if the standard HTTP parser removes it for chunked responses.
	// The parser still owns HTTP framing; no request is replayed.
	const maxHead = 1 << 20
	var raw []byte
	for lines := 0; lines <= 100; lines++ {
		var line []byte
		for {
			p, err := r.ReadSlice('\n')
			if len(raw)+len(line)+len(p) > maxHead || len(line)+len(p) > 65536 {
				return nil, errors.New("oversized TTS HTTP headers")
			}
			line = append(line, p...)
			if err != bufio.ErrBufferFull {
				if err != nil {
					return nil, err
				}
				break
			}
		}
		raw = append(raw, line...)
		if len(line) == 1 || bytes.Equal(line, []byte("\r\n")) {
			return raw, nil
		}
	}
	return nil, errors.New("too many TTS HTTP headers")
}

func parseTTSHead(raw []byte) (ttsHead, error) {
	r := textproto.NewReader(bufio.NewReader(bytes.NewReader(raw)))
	line, err := r.ReadLine()
	if err != nil {
		return ttsHead{}, err
	}
	version, rest, _ := strings.Cut(line, " ")
	code, _, _ := strings.Cut(strings.TrimLeft(rest, " "), " ")
	status, err := strconv.Atoi(code)
	if _, _, ok := http.ParseHTTPVersion(version); !ok || err != nil ||
		len(code) != 3 || status < 100 || status > 999 {
		return ttsHead{}, errors.New("invalid TTS HTTP status")
	}
	h, err := r.ReadMIMEHeader()
	if err != nil {
		return ttsHead{}, err
	}
	base, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	base = strings.TrimSpace(base)
	if len(base) > 128 {
		base = ""
	}
	head := ttsHead{Status: status, ContentType: base}
	if lengths := h.Values("Content-Length"); len(lengths) > 0 {
		// email.message (used by Python HTTPResponse) retains trailing
		// whitespace and any continuation in its first observed value;
		// textproto would normalize it. Preserve that distinction for
		// the original regex/limit check in read_mp3.
		length := lengths[0]
		lines := bytes.Split(raw, []byte("\n"))
		for i, line := range lines[1:] {
			field, value, ok := bytes.Cut(bytes.TrimSuffix(line, []byte("\r")), []byte(":"))
			if ok && bytes.EqualFold(field, []byte("Content-Length")) {
				length = string(bytes.TrimLeft(value, " \t"))
				if i+2 < len(lines) && len(lines[i+2]) > 0 && (lines[i+2][0] == ' ' || lines[i+2][0] == '\t') {
					length = "invalid"
				}
				break
			}
		}
		if len(length) > 64 {
			length = "invalid"
		}
		head.ContentLength = &length
	}
	return head, nil
}

func (t *chatTransport) openTTS(ctx context.Context, body []byte, key string) (*ttsReply, error) {
	return t.openAudio(ctx, body, key, t.ttsEndpoint, "audio/mpeg", t.ttsTimeout, false)
}

func (t *chatTransport) openAudio(ctx context.Context, body []byte, key, endpoint, accept string,
	timeout time.Duration, asr bool) (_ *ttsReply, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Close = true
	req.GetBody = nil
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", accept)
	conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, "tcp", req.URL.Host)
	if err != nil {
		return nil, err
	}
	r := &ttsReply{conn: conn, stop: context.AfterFunc(ctx, func() { _ = conn.Close() })}
	defer func() {
		if err != nil {
			r.close()
		}
	}()
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if t.tlsConfig != nil {
		cfg = t.tlsConfig.Clone()
	}
	cfg.ServerName = req.URL.Hostname()
	cfg.NextProtos = []string{"http/1.1"}
	idleConn := &idleAudioConn{Conn: conn, idle: timeout}
	tlsConn := tls.Client(idleConn, cfg)
	handshake, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err = tlsConn.HandshakeContext(handshake); err != nil {
		return nil, err
	}
	if asr {
		// CPython sends the already-materialized PCM JSON with sendall;
		// a slow upload must not gain a fresh deadline per TLS record.
		idleConn.writeUntil = time.Now().Add(timeout)
	}
	if err = req.Write(tlsConn); err != nil {
		return nil, err
	}
	idleConn.writeUntil = time.Time{}
	br := bufio.NewReaderSize(tlsConn, 4096)
	for {
		raw, readErr := boundedTTSHead(br)
		if readErr != nil {
			err = readErr
			return nil, err
		}
		if r.head, err = parseTTSHead(raw); err != nil {
			return nil, err
		}
		if r.head.Status == 100 {
			continue
		}
		// Python does not read upstream HTTP-error bodies. Return status
		// only there, and also allow Python to reject bad 2xx status/MIME
		// and malformed declared lengths before ever demanding audio.
		if r.head.Status == 200 {
			var resp *http.Response
			resp, r.framing = http.ReadResponse(bufio.NewReader(io.MultiReader(bytes.NewReader(raw), br)), req)
			if resp != nil {
				r.body = resp.Body
				r.contentLength = resp.ContentLength
				if asr && resp.ProtoMajor == 1 && resp.ProtoMinor == 0 &&
					hasRawChunked(raw) {
					r.framing = errors.New("HTTP/1.0 chunking is not safe ASR framing")
				}
			}
		}
		return r, nil
	}
}

func audioProgress(ctx context.Context, idle time.Duration, write func(byte, []byte) error) func() {
	// Idle timeouts are not an absolute HTTP request duration. Protect
	// the independent liveness of IPC without tightening them. Empty
	// heartbeats never carry or fabricate an upstream event.
	progress := time.NewTicker(max(time.Millisecond, min(5*time.Second, idle/2)))
	done := make(chan struct{})
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-progress.C:
				if err := write(wireProgress, nil); err != nil {
					return
				}
			}
		}
	}()
	return func() {
		progress.Stop()
		close(done)
		<-joined
	}
}

func serveTTS(ctx context.Context, next <-chan struct{}, transport *chatTransport,
	body []byte, key string, write func(byte, []byte) error, fail func(string)) {
	stopProgress := audioProgress(ctx, transport.ttsTimeout, write)
	defer stopProgress()
	reply, err := transport.openTTS(ctx, body, key)
	if err != nil {
		if ctx.Err() == nil {
			fail(workerFailure(err))
		}
		return
	}
	defer reply.close()
	var head []byte
	if reply.head.Status < 200 || reply.head.Status >= 300 {
		head, _ = json.Marshal(ttsHead{Status: reply.head.Status})
		_ = write(wireHTTP, append(head, '\n'))
		return
	}
	head, _ = json.Marshal(reply.head)
	if write(wireHeaders, head) != nil {
		return
	}
	select {
	case <-ctx.Done():
		return
	case <-next:
	}
	if reply.framing != nil || reply.body == nil {
		fail("tts_incomplete_audio")
		return
	}
	audio, err := io.ReadAll(io.LimitReader(reply.body, maxTTSOutput+1))
	if err != nil {
		if ctx.Err() == nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				fail("tts_incomplete_audio")
			} else {
				fail(workerFailure(err))
			}
		}
		return
	}
	if len(audio) > maxTTSOutput {
		fail("tts_incomplete_audio")
		return
	}
	_ = write(wireAudio, audio)
}
