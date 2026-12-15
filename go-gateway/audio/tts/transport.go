package tts

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"syscall"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/stepplan"
)

const OfficialEndpoint = stepplan.Origin + StepPlanPath
const fixtureDeadline = 15 * time.Second
const stepPlanIdle = 15 * time.Second

var providerKey = regexp.MustCompile("^[A-Za-z0-9_.+=/-]{20,512}$")

type LocalClient struct {
	endpoint string
	client *http.Client
	fixedOrigin bool
}

// NewLocalClient cannot address production: the host must be a literal
// loopback address and TLS roots must be explicitly supplied. The dial
// function also checks the exact address. Caller headers never pass upstream.
func NewLocalClient(origin string, roots *x509.CertPool) (*LocalClient, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Path != "" || u.ForceQuery ||
		u.RawQuery != "" || u.Fragment != "" || u.Port() == "" || roots == nil {
		return nil, errors.New("invalid TTS fixture origin")
	}
	ip, err := netip.ParseAddr(u.Hostname())
	port, portErr := strconv.Atoi(u.Port())
	if err != nil || !ip.IsLoopback() || portErr != nil || port <= 0 || port > 65535 {
		return nil, errors.New("invalid TTS fixture origin")
	}
	addr := u.Host
	dialer := net.Dialer{}
	tr := &http.Transport{
		Proxy: nil,
		DisableKeepAlives: true,
		DisableCompression: true,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots.Clone()},
		TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != addr {
				return nil, errors.New("invalid TTS fixture address")
			}
			return dialer.DialContext(ctx, network, address)
		},
	}
	return &LocalClient{
		endpoint: "https://" + addr + StepPlanPath,
		client: &http.Client{
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// NewStepPlanClient binds TTS to the verified public subscription origin.
// It does not accept a URL, proxy, TLS override, or fallback endpoint.
func NewStepPlanClient() *LocalClient {
	dialer := &net.Dialer{Timeout: stepPlanIdle}
	return fixedStepPlanClient(dialer.DialContext, nil, stepPlanIdle)
}

// Private injection is used only by same-origin loopback TLS tests.
func fixedStepPlanClient(dial func(context.Context, string, string) (net.Conn, error), roots *x509.CertPool, idle time.Duration) *LocalClient {
	tr := &http.Transport{
		DisableKeepAlives: true,
		DisableCompression: true,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
		TLSHandshakeTimeout: idle,
		ResponseHeaderTimeout: idle,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != "api.stepfun.com:443" {
				return nil, errors.New("invalid fixed TTS address")
			}
			conn, err := dial(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return idleConn{conn, idle}, nil
		},
	}
	return &LocalClient{
		endpoint: OfficialEndpoint,
		fixedOrigin: true,
		client: &http.Client{
			Transport: stepplan.Guard(tr),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

type idleConn struct {
	net.Conn
	wait time.Duration
}

func (c idleConn) Read(p []byte) (int, error) {
	if err := c.SetReadDeadline(time.Now().Add(c.wait)); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c idleConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(c.wait)); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

type result struct {
	status int
	code string
	outcome Outcome
	audio []byte
}

func (c *LocalClient) synthesize(ctx context.Context, prep speech, key string) result {
	out := result{status: http.StatusBadGateway, code: "upstream_unavailable",
		outcome: Outcome{Status: "unknown", Chars: prep.chars}}
	switch {
	case key == "":
		out.code, out.outcome.Status, out.outcome.Reason = "upstream_key_not_set", "released", "upstream_key_missing"
		out.outcome.Chars = 0 // Python missing-key fast path has no timing_json.
		return out
	case !providerKey.MatchString(key):
		out.code, out.outcome.Status, out.outcome.Reason = "upstream_key_invalid", "released", "upstream_key_invalid"
		return out
	}
	// Only the original isolated adapter uses a whole-request test bound.
	// The fixed adapter uses socket idle deadlines like the pinned Python TTS.
	if !c.fixedOrigin {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, fixtureDeadline)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(prep.wire))
	if err != nil {
		out.outcome.Reason = "upstream_unavailable"
		return out
	}
	req.GetBody = nil
	req.Close = true
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "audio/mpeg")
	resp, err := c.client.Do(req)
	if err != nil {
		out.outcome.Reason = failureReason(err)
		return out
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 600 {
		// Pinned urllib treats redirects as an explicit HTTP rejection, with
		// no second request. Only 4xx/5xx preserve the upstream status.
		out.outcome.Status = "released"
		out.outcome.Reason = "upstream_http_" + strconv.Itoa(resp.StatusCode)
		out.code = "upstream_error"
		if resp.StatusCode >= 400 {
			out.status = resp.StatusCode
		}
		return out
	}
	ct, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != 200 || err != nil || (ct != "audio/mpeg" && ct != "audio/mp3") {
		out.outcome.Reason = "tts_unexpected_response"
		return out
	}
	declared := resp.ContentLength
	if declared == 0 || declared > maxAudio {
		out.outcome.Reason = "tts_invalid_length"
		return out
	}
	audio, err := io.ReadAll(io.LimitReader(resp.Body, maxAudio+1))
	switch {
	case errors.Is(err, io.ErrUnexpectedEOF):
		out.outcome.Reason = "tts_incomplete_audio"
	case err != nil:
		out.outcome.Reason = failureReason(err)
	case len(audio) == 0 || len(audio) > maxAudio || declared >= 0 && int64(len(audio)) != declared:
		out.outcome.Reason = "tts_incomplete_audio"
	case len(audio) < 4 || !(bytes.HasPrefix(audio, []byte("ID3")) || audio[0] == 255 && audio[1]&224 == 224):
		out.outcome.Reason = "tts_invalid_audio"
	default:
		out.audio, out.status, out.code = audio, http.StatusOK, ""
		out.outcome.Status, out.outcome.Reason, out.outcome.Consumed = "settled", "tts_complete", &prep.credits
	}
	return out
}

func failureReason(err error) string {
	var netErr net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return "upstream_timeout"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	default:
		return "upstream_unavailable"
	}
}
