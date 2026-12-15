package stepplan

import (
 "io"
 "net/http"
 "strings"
 "testing"
)

type recording func(*http.Request) (*http.Response, error)
func (f recording) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFixedRoutesAndRedirect(t *testing.T) {
 attempts := 0
 c := client(recording(func(r *http.Request) (*http.Response, error) {
  attempts++
  if r.GetBody != nil { t.Fatal("replay function retained") }
  return &http.Response{StatusCode: 307, Header: http.Header{"Location": {Origin+"/v1/chat/completions"}}, Body: io.NopCloser(strings.NewReader(""))}, nil
 }))
 for _, path := range []string{"/chat/completions", "/messages", "/audio/asr/sse", "/audio/speech"} {
  req, _ := http.NewRequest("POST", Origin+"/step_plan/v1"+path, strings.NewReader("{}"))
  if _, err := c.Do(req); err == nil { t.Fatal("redirect permitted") }
 }
 if attempts != 4 { t.Fatalf("expected four first attempts only, got %d", attempts) }
}

func TestRejectBeforeTransport(t *testing.T) {
 c := client(recording(func(*http.Request) (*http.Response, error) { t.Fatal("denial reached transport"); return nil, nil }))
 for _, url := range []string{
  "http://api.stepfun.com/step_plan/v1/messages",
  "https://api.stepfun.com:443/step_plan/v1/messages",
  "https://evil.invalid/step_plan/v1/messages",
  Origin+"/v1/messages", Origin+"/step_plan/v1/%6dessages",
  Origin+"/step_plan/v1/messages?", Origin+"/step_plan/v1/messages#fragment",
 } {
  req, _ := http.NewRequest("POST", url, strings.NewReader("{}"))
  if _, err := c.Do(req); err == nil { t.Fatalf("permitted %s", url) }
 }
 req, _ := http.NewRequest("POST", Origin+"/step_plan/v1/messages", strings.NewReader("{}"))
 req.Host = "evil.invalid"
 if _, err := c.Do(req); err == nil { t.Fatal("host override allowed") }
 req.Host = host
 req.Header.Set("Idempotency-Key", "fixture")
 if _, err := c.Do(req); err == nil { t.Fatal("idempotency key allowed") }
}
