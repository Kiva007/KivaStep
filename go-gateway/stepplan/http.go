// Package stepplan provides the fixed-origin HTTP transport for the Go gateway.
package stepplan

import (
 "crypto/tls"
 "errors"
 "net"
 "net/http"
 "strings"
 "time"
)

const Origin = "https://api.stepfun.com"
const host = "api.stepfun.com"

var errDestination = errors.New("request does not match the Step Plan transport policy")
var errRedirect = errors.New("Step Plan redirects are disabled")

// NewHTTPClient uses public TLS roots and never honors proxy environment
// variables, follows redirects, or reuses HTTP connections. The caller must
// scope its request context to the applicable gateway route deadline.
func NewHTTPClient() *http.Client {
 protocols := new(http.Protocols)
 protocols.SetHTTP1(true)
 return client(&http.Transport{
  DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
  TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
  TLSHandshakeTimeout: 10 * time.Second,
  DisableKeepAlives: true,
  Protocols: protocols,
 })
}

func client(next http.RoundTripper) *http.Client {
 return &http.Client{
  Transport: guardedTransport{next},
  CheckRedirect: func(*http.Request, []*http.Request) error { return errRedirect },
 }
}

type guardedTransport struct { next http.RoundTripper }

func (g guardedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
 if r == nil || r.URL == nil { return nil, errDestination }
 u := r.URL
 if u.Scheme != "https" || u.Host != host || (r.Host != "" && r.Host != host) ||
  u.User != nil || u.Opaque != "" || u.RawPath != "" || u.RawQuery != "" ||
  u.ForceQuery || u.Fragment != "" || u.RawFragment != "" {
  return nil, errDestination
 }
 switch u.Path {
 case "/step_plan/v1/usage":
  if r.Method != http.MethodGet || (r.Body != nil && r.Body != http.NoBody) { return nil, errDestination }
 case "/step_plan/v1/chat/completions", "/step_plan/v1/messages",
  "/step_plan/v1/audio/asr/sse", "/step_plan/v1/audio/speech":
  if r.Method != http.MethodPost || r.Body == nil || r.Body == http.NoBody ||
   replayHeader(r.Header) { return nil, errDestination }
 default:
  return nil, errDestination
 }
 req := r.Clone(r.Context())
 req.GetBody = nil
 resp, err := g.next.RoundTrip(req)
 if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
  resp.Body.Close()
  return nil, errRedirect
 }
 return resp, err
}

func replayHeader(h http.Header) bool {
 for k := range h {
  if strings.EqualFold(k, "Idempotency-Key") || strings.EqualFold(k,"X-Idempotency-Key") { return true }
 }
 return false
}
