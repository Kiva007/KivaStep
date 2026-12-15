package chat

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/stepplan"
)

const upstreamChatPath = "/step_plan/v1/chat/completions"
const upstreamMessagesPath = "/step_plan/v1/messages"
const upstreamTTSPath = "/step_plan/v1/audio/speech"
const upstreamASRPath = "/step_plan/v1/audio/asr/sse"
const stepPlanEndpoint = "https://api.stepfun.com" + upstreamChatPath
const stepPlanMessagesEndpoint = "https://api.stepfun.com" + upstreamMessagesPath
const stepPlanTTSEndpoint = "https://api.stepfun.com" + upstreamTTSPath
const stepPlanASREndpoint = "https://api.stepfun.com" + upstreamASRPath

var errUpstreamTimeout = errors.New("upstream deadline exceeded")

// LocalTransport is intentionally safe for the isolated milestone: it cannot
// dial an arbitrary hostname, consult HTTP_PROXY, follow redirects, or retry.
type LocalTransport struct {
	transport *chatTransport
	key       string
}

type chatTransport struct {
	fixedStepPlan bool
	endpoint          string
	messagesEndpoint  string
	ttsEndpoint       string
	asrEndpoint       string
	ttsTimeout        time.Duration
	asrTimeout        time.Duration
	step5First        time.Duration
	nonstreamDeadline time.Duration
	idle              time.Duration
	dialTimeout       time.Duration
	tlsConfig         *tls.Config
}

type LocalTransportConfig struct {
	// Authority must be a literal loopback host plus a nonzero TCP port.
	// Path is built internally and cannot downgrade to the direct-pay /v1.
	Authority                 string
	MockKey                   string
	FirstEvent, Idle, Connect time.Duration
	// Test roots may be supplied, but certificate verification is mandatory.
	TLS *tls.Config
}

func NewLocalTransport(cfg LocalTransportConfig) (*LocalTransport, error) {
	host, port, err := net.SplitHostPort(cfg.Authority)
	if err != nil || !net.ParseIP(host).IsLoopback() || port == "0" || port == "" {
		return nil, errors.New("mock upstream must be a literal loopback address with port")
	}
	// Do not allow path, query, or a second authority in the port.
	for _, c := range port {
		if c < '0' || c > '9' {
			return nil, errors.New("invalid mock port")
		}
	}
	if cfg.TLS != nil && cfg.TLS.InsecureSkipVerify {
		return nil, errors.New("TLS certificate verification is required")
	}
	if cfg.FirstEvent <= 0 || cfg.Idle <= 0 || cfg.Connect <= 0 {
		return nil, errors.New("all timeout budgets must be positive")
	}
	var tlsCfg *tls.Config
	if cfg.TLS != nil {
		tlsCfg = cfg.TLS.Clone()
	}
	return &LocalTransport{
		key: cfg.MockKey,
		transport: &chatTransport{
			endpoint:         (&url.URL{Scheme: "https", Host: cfg.Authority, Path: upstreamChatPath}).String(),
			messagesEndpoint: (&url.URL{Scheme: "https", Host: cfg.Authority, Path: upstreamMessagesPath}).String(),
			ttsEndpoint:      (&url.URL{Scheme: "https", Host: cfg.Authority, Path: upstreamTTSPath}).String(),
			asrEndpoint:      (&url.URL{Scheme: "https", Host: cfg.Authority, Path: upstreamASRPath}).String(),
			ttsTimeout:       cfg.Idle,
			asrTimeout:       cfg.Idle,
			step5First:       cfg.FirstEvent, idle: cfg.Idle, dialTimeout: cfg.Connect, tlsConfig: tlsCfg,
		},
	}, nil
}

// NewStepPlanTransport binds the existing protocol and timeout machinery to
// the fixed subscription origin. It does not dial or start a gateway.
func NewStepPlanTransport(key string) (*LocalTransport, error) {
 if !stepplan.ValidProviderKey(key) { return nil, errors.New("invalid Step Plan provider credential") }
 return &LocalTransport{key:key, transport:&chatTransport{
  fixedStepPlan:true, endpoint:stepPlanEndpoint, messagesEndpoint:stepPlanMessagesEndpoint,
  ttsEndpoint:stepPlanTTSEndpoint, asrEndpoint:stepPlanASREndpoint,
  ttsTimeout:15*time.Second, asrTimeout:15*time.Second, step5First:100*time.Second,
  idle:15*time.Second, dialTimeout:15*time.Second, nonstreamDeadline:110*time.Second,
 }},nil
}

type session struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	first    *time.Timer
	deadline time.Time
	idle     time.Duration
	resp     *http.Response
}

func (t *LocalTransport) open(parent context.Context, body []byte, step5 bool) (*session, error) {
	return t.transport.open(parent, body, step5, t.key)
}

func (t *chatTransport) open(parent context.Context, body []byte, step5 bool, key string) (*session, error) {
	var absolute time.Duration
	if step5 {
		absolute = t.step5First
	}
	return t.openWithBudget(parent, t.endpoint, body, key, absolute, t.dialTimeout, false)
}

func (t *chatTransport) openNonstream(parent context.Context, body []byte, key string) (*session, error) {
	// Match Python nonstream's dial/read backstop, with an absolute
	// context deadline armed once for the entire upstream operation.
	return t.openWithBudget(parent, t.endpoint, body, key, t.nonstreamDeadline, t.nonstreamDeadline, false)
}

func (t *chatTransport) openMessages(parent context.Context, body []byte, key string, streamed bool) (*session, error) {
	if streamed {
		// Match the *deployed* Python Messages transport, which is not
		// Chat SSE's stricter first-complete-event/15s-idle policy:
		// after TCP/TLS, one hard deadline for response headers; then
		// every body read gets the full old budget, first or later.
		s, err := t.openWithBudget(parent, t.messagesEndpoint, body, key, t.step5First, t.dialTimeout, true)
		if err != nil {
			return nil, err
		}
		if err := s.firstEvent(); err != nil {
			s.close()
			return nil, err
		}
		s.idle = t.step5First
		return s, nil
	}
	return t.openWithBudget(parent, t.messagesEndpoint, body, key, t.nonstreamDeadline, t.nonstreamDeadline, false)
}

func (t *chatTransport) openWithBudget(parent context.Context, endpoint string, body []byte, key string,
	absolute, connect time.Duration, afterConnect bool) (*session, error) {
	ctx, cancel := context.WithCancelCause(parent)
	s := &session{ctx: ctx, cancel: cancel, idle: t.idle}
	timeout := t.idle
	if absolute > 0 {
		timeout = absolute
	}
	var mu sync.Mutex
	var timer *time.Timer
	var deadline time.Time
	armedOrFinished := false
	arm := func() {
		mu.Lock()
		defer mu.Unlock()
		if !armedOrFinished {
			armedOrFinished = true
			deadline = time.Now().Add(absolute)
			timer = time.AfterFunc(absolute, func() { cancel(errUpstreamTimeout) })
		}
	}
	if absolute > 0 {
		if !afterConnect {
			arm()
		} else {
			ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
				GotConn: func(httptrace.GotConnInfo) { arm() },
			})
		}
	}
	dial := (&net.Dialer{Timeout: connect}).DialContext
	transport := &http.Transport{
		Proxy: nil, DialContext: dial, TLSClientConfig: t.tlsConfig,
		TLSHandshakeTimeout: connect, ResponseHeaderTimeout: timeout,
		DisableCompression: true, DisableKeepAlives: true, MaxResponseHeaderBytes: 1 << 20,
		// One HTTP/1 connection per request is explicit in this parity slice.
		// The prototype must not replay a model POST on a reused connection.
		TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
	}
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if t.fixedStepPlan { client.Transport = stepplan.Guard(transport) }
	collectDeadline := func() {
		mu.Lock()
		// Trace hooks can be invoked concurrently, so an old callback
		// cannot mutate the session after handing it to the caller.
		armedOrFinished = true
		s.first, s.deadline = timer, deadline
		mu.Unlock()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		collectDeadline()
		s.close()
		return nil, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	s.resp, err = client.Do(req)
	collectDeadline()
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		s.close()
		return nil, err
	}
	if s.first != nil && !time.Now().Before(s.deadline) {
		s.close()
		return nil, errUpstreamTimeout
	}
	return s, nil
}

func (s *session) close() {
	if s.first != nil {
		s.first.Stop()
	}
	s.cancel(nil)
	if s.resp != nil {
		s.resp.Body.Close()
	}
}

func (s *session) firstEvent() error {
	if s.first == nil {
		return nil
	}
	if !time.Now().Before(s.deadline) || !s.first.Stop() {
		return errUpstreamTimeout
	}
	s.first = nil
	return nil
}

func (s *session) sse() bool {
	media, _, err := mime.ParseMediaType(s.resp.Header.Get("Content-Type"))
	return err == nil && media == "text/event-stream"
}

type sessionReader struct{ s *session }

func (r sessionReader) Read(p []byte) (int, error) {
	s := r.s
	if cause := context.Cause(s.ctx); cause != nil {
		return 0, cause
	}
	// The first event uses a hard total budget, across TLS, headers and
	// arbitrary partial chunks. Later reads only time out on idle I/O.
	var idle *time.Timer
	if s.first == nil {
		idle = time.AfterFunc(s.idle, func() { s.cancel(errUpstreamTimeout) })
	}
	n, err := s.resp.Body.Read(p)
	if idle != nil && !idle.Stop() {
		return 0, errUpstreamTimeout
	}
	if cause := context.Cause(s.ctx); cause != nil {
		return 0, cause
	}
	return n, err
}

func (s *session) errorBody(max int64) []byte {
	// Limit and time-bound any response from the mock. A 3xx never goes to
	// the client as a redirect (nor do we copy Location).
	data, _ := io.ReadAll(io.LimitReader(sessionReader{s}, max))
	return data
}

var errInvalidJSONWire = errors.New("invalid or oversized complete HTTP JSON response")

func (s *session) nonstreamBody(max int64) ([]byte, error) {
	if s.resp.ContentLength > max {
		return nil, errInvalidJSONWire
	}
	data, err := io.ReadAll(io.LimitReader(sessionReader{s}, max+1))
	if errors.Is(err, io.ErrUnexpectedEOF) {
		// Known incomplete entity framing (short Content-Length or
		// missing chunk terminator) must not yield a billable
		// success even if the partial body happens to look like JSON.
		return nil, errInvalidJSONWire
	}
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, errInvalidJSONWire
	}
	// Only after reading the full entity may the absolute timer be stopped.
	if err := s.firstEvent(); err != nil {
		return nil, err
	}
	return data, nil
}
