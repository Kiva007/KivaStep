package asr

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Kiva007/KivaStep/go-gateway/stepplan"
)

const (
	asrTimeout = 15 * time.Second
	maxLine = 128 << 10
	maxStream = 2 << 20
	deltaType = "transcript.text.delta"
	doneType = "transcript.text.done"
)

var (
	upstreamKey = regexp.MustCompile("^[A-Za-z0-9_.+=/-]{20,512}$")
	errFixtureAddress = errors.New("ASR requires verified numeric loopback TLS")
)

type codeError string
func (e codeError) Error() string { return string(e) }

type Client struct {
	http *http.Client
	url string
	key string
}

// NewLoopbackClient accepts only a numeric loopback endpoint with explicit
// fixture trust. It cannot contact the public Step Plan service.
func NewLoopbackClient(addr, key string, roots *x509.CertPool) (*Client, error) {
	host, port, err := net.SplitHostPort(addr)
	p, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || p == 0 || net.ParseIP(host) == nil ||
		!net.ParseIP(host).IsLoopback() || roots == nil {
		return nil, errFixtureAddress
	}
	return newClient(addr,"https://"+addr+StepPlanPath,key,roots.Clone(),false),nil
}

// NewStepPlanClient keeps ASR's idle read/write limits on the fixed origin.
func NewStepPlanClient(key string) (*Client,error) {
 if !stepplan.ValidProviderKey(key) { return nil,codeError("upstream_key_invalid") }
 return newClient("api.stepfun.com:443",stepplan.Origin+StepPlanPath,key,nil,true),nil
}

func newClient(addr, endpoint, key string, roots *x509.CertPool, fixed bool) *Client {
 dialer := &net.Dialer{Timeout: asrTimeout}
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		DisableKeepAlives: true,
		DisableCompression: true,
		ResponseHeaderTimeout: asrTimeout,
		TLSHandshakeTimeout: asrTimeout,
		// Non-nil empty TLSNextProto excludes HTTP/2; no pool or replay.
		TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
		DialContext: func(ctx context.Context, network, dest string) (net.Conn, error) {
			if dest != addr {
				return nil, errFixtureAddress
			}
			c, err := dialer.DialContext(ctx, network, dest)
			if err != nil {
				return nil, err
			}
			return idleConn{c}, nil
		},
	}
	var rt http.RoundTripper = transport
	if fixed { rt = stepplan.Guard(transport) }
	return &Client{
		http: &http.Client{Transport: rt, CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}},
		url: endpoint,
		key: key,
	}
}

type idleConn struct { net.Conn }

func (c idleConn) Read(b []byte) (int, error) {
	if err := c.SetReadDeadline(time.Now().Add(asrTimeout)); err != nil {
		return 0, err
	}
	return c.Conn.Read(b)
}
func (c idleConn) Write(b []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(asrTimeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

func (c *Client) open(ctx context.Context, prepared request) (*http.Response, error) {
	if c == nil || c.http == nil || c.key == "" {
		return nil, codeError("upstream_key_missing")
	}
	if !upstreamKey.MatchString(c.key) {
		return nil, codeError("upstream_key_invalid")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(prepared.wire))
	if err != nil {
		return nil, codeError("upstream_unavailable")
	}
	req.GetBody = nil
	req.Close = true
	req.Header.Set("Authorization", "Bearer " + c.key)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	return c.http.Do(req)
}

type event struct {
	kind string
	wire []byte
}
type eventReader struct {
	b *bufio.Reader
	total int
	key string
}
func readEvents(body io.Reader, secret string) *eventReader {
	return &eventReader{b: bufio.NewReaderSize(body, maxLine+1), key: secret}
}

// checkValue rejects duplicate JSON names, including inside extension
// objects, and keeps parsing bounded independently of the SSE line limits.
func checkValue(d *json.Decoder, depth int, key string) bool {
	if depth > 128 {
		return false
	}
	t, err := d.Token()
	if err != nil {
		return false
	}
	switch t {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			name, err := d.Token()
			s, ok := name.(string)
			if err != nil || !ok || seen[s] || (key != "" && strings.Contains(s, key)) || !checkValue(d, depth+1, key) {
				return false
			}
			seen[s] = true
		}
		last, err := d.Token()
		return err == nil && last == json.Delim('}')
	case json.Delim('['):
		for d.More() {
			if !checkValue(d, depth+1, key) {
				return false
			}
		}
		last, err := d.Token()
		return err == nil && last == json.Delim(']')
	case json.Delim('}'), json.Delim(']'):
		return false
	default:
		s, _ := t.(string)
		return key == "" || !strings.Contains(s, key)
	}
}

func (r *eventReader) next() (event, error) {
	var data [][]byte
	name := ""
	hasName := false
	for {
		line, err := r.b.ReadSlice('\n')
		r.total += len(line)
		if len(line) > maxLine || r.total > maxStream || errors.Is(err, bufio.ErrBufferFull) {
			return event{}, codeError("asr_response_too_large")
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return event{}, codeError("asr_incomplete_stream")
			}
			return event{}, err
		}
		line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
		if len(line) == 0 {
			if len(data) == 0 {
				name, hasName = "", false
				continue
			}
			raw := bytes.Join(data, []byte("\n"))
			d := json.NewDecoder(bytes.NewReader(raw))
			d.UseNumber()
			if !utf8.Valid(raw) || !checkValue(d, 0, r.key) {
				return event{}, codeError("asr_invalid_event")
			}
			if _, err := d.Token(); err != io.EOF {
				return event{}, codeError("asr_invalid_event")
			}
			var obj fields
			if json.Unmarshal(raw, &obj) != nil || obj == nil {
				return event{}, codeError("asr_invalid_event")
			}
			kind, _ := asString(obj["type"])
			if hasName && name != "message" && name != kind {
				return event{}, codeError("asr_invalid_event")
			}
			field := ""
			switch kind {
			case deltaType:
				field = "delta"
			case doneType:
				field = "text"
			case "error":
				return event{}, codeError("asr_upstream_error")
			default:
				return event{}, codeError("asr_invalid_event")
			}
			if _, ok := asString(obj[field]); !ok {
				return event{}, codeError("asr_invalid_event")
			}
			var wire bytes.Buffer
			if hasName {
				wire.WriteString("event: " + name + "\n")
			}
			for _, part := range data {
				wire.WriteString("data: ")
				wire.Write(part)
				wire.WriteByte('\n')
			}
			wire.WriteByte('\n')
			return event{kind: kind, wire: wire.Bytes()}, nil
		}
		if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			value, _ = bytes.CutPrefix(value, []byte(" "))
			data = append(data, bytes.Clone(value))
		} else if value, ok := bytes.CutPrefix(line, []byte("event:")); ok {
			value, _ = bytes.CutPrefix(value, []byte(" "))
			name, hasName = string(value), true
		}
	}
}
