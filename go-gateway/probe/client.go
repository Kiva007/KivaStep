package probe

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/stepplan"
)

const UsagePath = "/step_plan/v1/usage"
const maxReply = 1 << 20

var ErrUsage = errors.New("Step Plan quota probe failed")
var ErrOrigin = errors.New("quota probe fixture must use numeric loopback and explicit TLS roots")

type Client struct {
	url string
	http *http.Client
}

// NewLoopbackClient is for isolated mock acceptance only. It cannot reach
// a production host. Each GET uses one fresh HTTP/1.1 connection, with no
// proxy, redirect, TLS-verification bypass or application retry.
func NewLoopbackClient(address string, roots *x509.CertPool) (*Client, error) {
	ip, err := netip.ParseAddrPort(address)
	if err != nil || !ip.Addr().IsLoopback() || ip.Port() == 0 || roots == nil {
		return nil, ErrOrigin
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	tr := &http.Transport{
		DialContext: dialer.DialContext,
		TLSClientConfig: &tls.Config{RootCAs: roots.Clone(), MinVersion: tls.VersionTLS12},
		TLSNextProto: make(map[string]func(string, *tls.Conn) http.RoundTripper),
		DisableKeepAlives: true,
		DisableCompression: true,
		MaxResponseHeaderBytes: 64 << 10,
	}
	return &Client{
		url: "https://" + ip.String() + UsagePath,
		http: &http.Client{
			Transport: tr,
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// NewStepPlanClient binds quota reads to the fixed subscription origin.
func NewStepPlanClient() *Client {
 httpClient := stepplan.NewHTTPClient()
 httpClient.Timeout = 5*time.Second
 return &Client{url:stepplan.Origin+UsagePath,http:httpClient}
}

func (c *Client) Fetch(ctx context.Context, key string) (*Snapshot, error) {
	if c == nil || c.http == nil || key == "" {
		return nil, ErrUsage
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return nil, ErrUsage
	}
	request.Header.Set("Authorization", "Bearer " + key)
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
	response, err := c.http.Do(request)
	if err != nil {
		return nil, ErrUsage
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, ErrUsage
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxReply+1))
	if err != nil || len(body) > maxReply {
		return nil, ErrUsage
	}
	return Parse(body)
}

type Window struct {
	snapshot *Snapshot
	PreAt time.Time
}

type Measurement struct {
	Result
	PreAt, PostAt time.Time
}

func (c *Client) Start(ctx context.Context, key string) *Window {
	s, err := c.Fetch(ctx, key)
	if err != nil || s.Remaining() == nil {
		return nil
	}
	return &Window{snapshot: s, PreAt: time.Now().UTC().Truncate(time.Second)}
}

func (c *Client) Finish(ctx context.Context, w *Window, key string) *Measurement {
	if w == nil || w.snapshot == nil {
		return nil
	}
	postAt := time.Now().UTC().Truncate(time.Second)
	s, _ := c.Fetch(ctx, key)
	r := Assess(w.snapshot, s)
	return &Measurement{Result: *r, PreAt: w.PreAt, PostAt: postAt}
}
