package chat

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const realtimeURIAuthority = "api.stepfun.com"
const realtimeURIPath = "/step_plan/v1/realtime?model=stepaudio-2.5-realtime"
const realtimeFixtureHello = "kivastep/step-plan/offline-test-only/realtime_wss/v9"
const websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
const realtimeCopySize = 32 * 1024

type realtimeFixture struct {
	addr string
	host string
	tls  *tls.Config
	wait time.Duration
	dial func(context.Context, string, string) (net.Conn, error)
}

// The private v9 worker constructor is deliberately loopback-only.
// The separate fixed-origin client is not registered in StepPlanWorker.
func newRealtimeFixture(addr string, roots *x509.CertPool, wait time.Duration) (*realtimeFixture, error) {
	host, port, err := net.SplitHostPort(addr)
	p, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || !net.ParseIP(host).IsLoopback() || perr != nil || p == 0 || roots == nil || wait <= 0 {
		return nil, errors.New("realtime fixture requires loopback authority and private test roots")
	}
	return &realtimeFixture{addr: addr, host: host, wait: wait, tls: &tls.Config{
		ServerName: host, RootCAs: roots, MinVersion: tls.VersionTLS12,
	}}, nil
}

var errRealtimeHandshake = errors.New("realtime upgrade failed")

func headerHasToken(value, expected string) bool {
	for _, token := range strings.Split(value, ",") {
		if strings.EqualFold(strings.TrimSpace(token), expected) {
			return true
		}
	}
	return false
}

// upgrade owns only verified TLS+HTTP. Every WS wire byte after the checked
// HTTP 101, including bytes buffered in that very read, goes back to Python.
func (t *realtimeFixture) upgrade(ctx context.Context, key string) (_ net.Conn, _ io.Reader, _ func(), err error) {
	dial := t.dial
	if dial == nil {
		dial = (&net.Dialer{Timeout: t.wait}).DialContext
	}
	raw, err := dial(ctx, "tcp", t.addr)
	if err != nil {
		return nil, nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	clean := func() { stop(); _ = raw.Close() }
	defer func() {
		if err != nil {
			clean()
		}
	}()
	secured := tls.Client(raw, t.tls)
	_ = secured.SetDeadline(time.Now().Add(t.wait))
	if err = secured.HandshakeContext(ctx); err != nil {
		return nil, nil, nil, err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return nil, nil, nil, err
	}
	challenge := base64.StdEncoding.EncodeToString(nonce[:])
	digest := sha1.Sum([]byte(challenge + websocketGUID)) // RFC 6455 Upgrade proof, not credential hashing.
	expected := base64.StdEncoding.EncodeToString(digest[:])
	req := "GET " + realtimeURIPath + " HTTP/1.1\r\nHost: " + t.host +
		"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + challenge +
		"\r\nSec-WebSocket-Version: 13\r\nAuthorization: Bearer " + key +
		"\r\nUser-Agent: kivastep-rt-gateway/1.0\r\n\r\n"
	_ = secured.SetWriteDeadline(time.Now().Add(t.wait))
	if _, err = io.WriteString(secured, req); err != nil {
		return nil, nil, nil, err
	}
	_ = secured.SetReadDeadline(time.Now().Add(t.wait))
	bounded := &io.LimitedReader{R: secured, N: 64 * 1024}
	input := bufio.NewReaderSize(bounded, 4096)
	resp, err := http.ReadResponse(input, &http.Request{Method: http.MethodGet})
	if err != nil {
		return nil, nil, nil, errRealtimeHandshake
	}
	accepts := resp.Header.Values("Sec-WebSocket-Accept")
	upgrades := resp.Header.Values("Upgrade")
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.ProtoMajor != 1 || resp.ProtoMinor < 1 ||
		!headerHasToken(strings.Join(resp.Header.Values("Connection"), ","), "upgrade") ||
		len(upgrades) != 1 || !strings.EqualFold(upgrades[0], "websocket") ||
		len(accepts) != 1 || accepts[0] != expected ||
		len(resp.Header.Values("Sec-WebSocket-Extensions")) != 0 || len(resp.Header.Values("Sec-WebSocket-Protocol")) != 0 {
		return nil, nil, nil, errRealtimeHandshake
	}
	// Retain the same reader so that frames next to the header CRLF survive.
	// Huge/slow frames are still subject to Python's existing WS/session limits.
	bounded.N = math.MaxInt64
	_ = secured.SetDeadline(time.Time{})
	return secured, input, clean, nil
}

func realtimeCopy(to io.Writer, from io.Reader, buf []byte) {
	// Disable ReadFrom/WriteTo fast paths: fixed buffer and natural socket
	// backpressure, never a queue of frames or a whole audio payload in Go.
	_, _ = io.CopyBuffer(struct{ io.Writer }{to}, struct{ io.Reader }{from}, buf)
}

func isSyntheticAudioKey(key string) bool {
	return key == "synthetic-provider-fixture-not-a-secret" || key == "rotated-provider-fixture-not-a-secret"
}

func (t *realtimeFixture) serve(conn net.Conn) {
	defer conn.Close()
	fail := func(reason string) { _ = writeWire(conn, wireFailure, []byte(reason)) }
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	k, hello, err := readWire(conn, 128)
	if err != nil || k != wireHello || string(hello) != realtimeFixtureHello {
		fail("go_worker_ipc_failure")
		return
	}
	if writeWire(conn, wireHelloAck, hello) != nil {
		return
	}
	k, raw, err := readWire(conn, 1024)
	if err != nil || k != wireStart {
		fail("go_worker_ipc_failure")
		return
	}
	var start struct {
		Version    int    `json:"version"`
		Credential string `json:"credential"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	valid := json.Valid(raw) && dec.Decode(&start) == nil
	clear(raw)
	if !valid || start.Version != 9 || !isSyntheticAudioKey(start.Credential) {
		fail("go_worker_ipc_failure")
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = conn.SetDeadline(time.Time{})
	originReady := make(chan net.Conn, 1)
	sendDone := make(chan struct{})
	go func() {
		defer cancel()
		defer close(sendDone)
		// A closed private socket can cancel dial/TLS/Upgrade. A well-behaved
		// Python client writes no WS byte until the ready acknowledgement.
		buf := make([]byte, realtimeCopySize)
		n, err := conn.Read(buf)
		if n == 0 || err != nil {
			return
		}
		select {
		case origin := <-originReady:
			if _, err := origin.Write(buf[:n]); err != nil {
				return
			}
			realtimeCopy(origin, conn, buf)
		case <-ctx.Done():
		}
	}()
	defer func() {
		cancel()
		_ = conn.Close() // unblocks the copy goroutine on all exit paths
		<-sendDone
	}()
	secure, input, clean, err := t.upgrade(ctx, start.Credential)
	start.Credential = ""
	_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err != nil {
		if ctx.Err() == nil {
			fail("upstream_unavailable")
		}
		return
	}
	defer clean()
	if writeWire(conn, wireHeaders, nil) != nil {
		return
	}
	_ = conn.SetWriteDeadline(time.Time{})
	originReady <- secure
	realtimeCopy(conn, input, make([]byte, realtimeCopySize))
}
