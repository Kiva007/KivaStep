//go:build linux

package stateproof

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const nginxAdmissionPath = "/step_plan/v1/chat/completions"
const nginxFixtureUpstreamKey = "synthetic-nginx-admission-only"
const nginxFixtureMemberKey = "ksm_fixture_x"
const nginxFixtureRejectKey = "ksm_fixture_invalid"

var nginxFixturePath = regexp.MustCompile(`^/[a-zA-Z0-9/_.-]+$`)

// The explicit opt-in is meaningful: without it, running the ordinary Go
// suite does not need Nginx or examine host listeners. Once opted in, a missing
// dependency or failed isolation preflight is a failure, never a silent skip.
func nginxAdmissionPreflight(t *testing.T) string {
	t.Helper()
	switch os.Getenv("KIVASTEP_RUN_NGINX_ADMISSION") {
	case "":
		t.Skip("set KIVASTEP_RUN_NGINX_ADMISSION=1 only on an isolated Linux host")
	case "1":
	default:
		t.Fatal("invalid Nginx fixture opt-in; expected exactly 1")
	}
	if os.Geteuid() == 0 {
		t.Fatal("Nginx admission fixture refuses root; use an unprivileged isolated host")
	}
	protected := map[uint64]bool{80: true, 443: true, 8765: true, 8766: true, 8767: true, 8775: true}
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("cannot check for a live ingress: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) == 0 || !strings.Contains(lines[0], "local_address") {
			t.Fatal("cannot interpret ingress preflight")
		}
		for _, line := range lines[1:] {
			fields := strings.Fields(line)
			if len(fields) < 4 {
				t.Fatal("cannot interpret listener entry")
			}
			if fields[3] != "0A" {
				continue
			}
			_, hex, ok := strings.Cut(fields[1], ":")
			port, err := strconv.ParseUint(hex, 16, 16)
			if !ok || err != nil {
				t.Fatal("cannot interpret listener port")
			}
			if protected[port] {
				t.Fatalf("refusing Nginx admission fixture: conventional live port %d is listening; use an isolated host", port)
			}
		}
	}
	nginx, err := exec.LookPath("nginx")
	if err != nil || !filepath.IsAbs(nginx) {
		t.Fatalf("installed Nginx executable unavailable: %v", err)
	}
	return nginx
}

func startAdmissionNginx(t *testing.T, executable, backend string) string {
	t.Helper()
	backend = strings.TrimPrefix(backend, "http://")
	host, _, err := net.SplitHostPort(backend)
	if err != nil || host != "127.0.0.1" {
		t.Fatal("test backend is not an IPv4 loopback listener")
	}
	prefix := t.TempDir()
	if !nginxFixturePath.MatchString(prefix) {
		t.Fatal("unsupported temporary Nginx path")
	}
	guard, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	edge := guard.Addr().String()
	pidfile := filepath.Join(prefix, "nginx.pid")
	cfg := filepath.Join(prefix, "nginx.conf")
	// No include or package-default paths. Explicit temp directories matter
	// even for modules that won't receive a fixture request.
	config := fmt.Sprintf(`
daemon off;
master_process off;
pid %s;
lock_file %s/nginx.lock;
error_log stderr notice;
events { worker_connections 32; }
http {
    access_log off;
    client_body_temp_path %s/client;
    proxy_temp_path %s/proxy;
    fastcgi_temp_path %s/fastcgi;
    uwsgi_temp_path %s/uwsgi;
    scgi_temp_path %s/scgi;
    server {
        listen %s;
        server_name _;
        client_body_timeout 5s;
        location = /step_plan/v1/chat/completions {
            client_max_body_size 16m;
            proxy_pass http://%s;
            proxy_http_version 1.1;
            proxy_request_buffering on;
            proxy_buffering off;
            proxy_next_upstream off;
            proxy_connect_timeout 2s;
            proxy_send_timeout 5s;
            proxy_read_timeout 5s;
        }
        location / { return 404; }
    }
}
`, pidfile, prefix, prefix, prefix, prefix, prefix, prefix, edge, backend)
	if err := os.WriteFile(cfg, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	logfile := filepath.Join(prefix, "nginx.log")
	log, err := os.OpenFile(logfile, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, executable, "-e", "stderr", "-p", prefix+"/", "-c", cfg)
	cmd.Dir = prefix
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LANG=C", "HOME=" + prefix, "TMPDIR=" + prefix}
	cmd.Stdout, cmd.Stderr = log, log
	// Keep the kernel-allocated port until the subprocess is ready to bind.
	// If another process wins the bind race, this process cannot create its
	// private PID file; the test will never send to an unverified listener.
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	timeout := time.NewTimer(5 * time.Second)
	t.Cleanup(func() { timeout.Stop() })
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-done:
			data, _ := os.ReadFile(logfile)
			t.Fatalf("private Nginx startup failed: %v\n%s", waitErr, data)
		case <-timeout.C:
			data, _ := os.ReadFile(logfile)
			t.Fatalf("private Nginx startup not verified\n%s", data)
		case <-tick.C:
			if data, err := os.ReadFile(pidfile); err == nil && strings.TrimSpace(string(data)) == strconv.Itoa(cmd.Process.Pid) {
				select {
				case <-done:
					t.Fatalf("private Nginx exited during startup: %v", waitErr)
				default:
					return edge
				}
			}
		}
	}
}

type nginxAdmissionBody struct {
	io.ReadCloser
	reads *atomic.Int64
}

func (b nginxAdmissionBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	return b.ReadCloser.Read(p)
}

func nginxAdmissionSocket(t *testing.T, edge string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", edge, 3*time.Second)
	mustError(t, err, nil)
	t.Cleanup(func() { _ = conn.Close() })
	mustError(t, conn.SetDeadline(time.Now().Add(6*time.Second)), nil)
	return conn, bufio.NewReader(conn)
}

func nginxFixtureResponse(t *testing.T, r *bufio.Reader, status int, code string) {
	t.Helper()
	resp, err := http.ReadResponse(r, &http.Request{Method: http.MethodPost})
	mustError(t, err, nil)
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	mustError(t, err, nil)
	if resp.StatusCode != status || !strings.Contains(string(body), code) ||
		strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") ||
		strings.Contains(string(body), "[DONE]") {
		t.Fatalf("unexpected rejection: HTTP %d, body %q", resp.StatusCode, body)
	}
}

// On an unprivileged isolated Linux host with Nginx 1.19.5+ installed:
// KIVASTEP_RUN_NGINX_ADMISSION=1 go test -race -run ^TestChatAdmissionThroughBufferedNginx$ -count=1 -v
// Run from experiments/stateproof. No internet, deployment, or live fixtures.
func TestChatAdmissionThroughBufferedNginx(t *testing.T) {
	nginx := nginxAdmissionPreflight(t)
	var posts, ingress, appReads atomic.Int64
	allowDone := make(chan struct{})
	var allowOnce sync.Once
	releaseStream := func() { allowOnce.Do(func() { close(allowDone) }) }
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		if r.Method != http.MethodPost || r.URL.RequestURI() != nginxAdmissionPath ||
			r.Header.Get("Authorization") != "Bearer "+nginxFixtureUpstreamKey {
			t.Error("unexpected synthetic upstream route")
			return
		}
		wire, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		if err != nil || !strings.Contains(string(wire), `"include_usage":true`) {
			t.Error("synthetic upstream did not receive forced usage")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"id\":\"nginx-proof\",\"model\":\"step-5\",\"choices\":[{\"delta\":{\"content\":\"synthetic result\"}}]}\n\n")
		w.(http.Flusher).Flush()
		// Do not let the terminal frame hide accidental response buffering.
		select {
		case <-allowDone:
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			return
		}
		_, _ = io.WriteString(w, "data: {\"id\":\"nginx-proof\",\"model\":\"step-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":69,\"completion_tokens\":5,\"total_tokens\":74,\"prompt_tokens_details\":{\"cached_tokens\":30}}}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(upstream.Close)
	// Cleanup must unlock the upstream before closing its test server.
	t.Cleanup(releaseStream)
	tlsCfg := upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsCfg.InsecureSkipVerify = false
	tr, err := chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: strings.TrimPrefix(upstream.URL, "https://"), MockKey: nginxFixtureUpstreamKey,
		TLS: tlsCfg, FirstEvent: 3 * time.Second, Idle: 5 * time.Second, Connect: 2 * time.Second,
	})
	mustError(t, err, nil)
	state, _ := rpcFixture(t, 2*time.Second)
	ctx := context.Background()
	tx, err := state.state.db.BeginTx(ctx, nil)
	mustError(t, err, nil)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "UPDATE members SET budget=1500 WHERE id='member-x'")
	mustError(t, err, nil)
	mustError(t, tx.Commit(), nil)
	handler := &chat.Handler{Transport: tr, Ledger: sliceAdmission{state: state}, Slots: &chat.Slots{}}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := fmt.Sprintf("%032x", ingress.Add(1))
		r = r.WithContext(context.WithValue(r.Context(), sliceContextKey{}, &sliceInvocation{id: id}))
		r.Body = nginxAdmissionBody{ReadCloser: r.Body, reads: &appReads}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(backend.Close)
	edge := startAdmissionNginx(t, nginx, backend.URL)

	t.Run("oversized_declared_rejected_at_ingress", func(t *testing.T) {
		c, br := nginxAdmissionSocket(t, edge)
		_, err := fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: fixture\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", nginxAdmissionPath, nginxFixtureMemberKey, (16<<20)+1)
		mustError(t, err, nil)
		nginxFixtureResponse(t, br, 413, "")
		if ingress.Load() != 0 || posts.Load() != 0 || appReads.Load() != 0 {
			t.Fatal("413 made it through the temporary edge")
		}
	})

	t.Run("buffered_before_invalid_key_rejection", func(t *testing.T) {
		c, br := nginxAdmissionSocket(t, edge)
		_, err := fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: fixture\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", nginxAdmissionPath, nginxFixtureRejectKey, len(preBodyJSON))
		mustError(t, err, nil)
		mustError(t, c.SetReadDeadline(time.Now().Add(200*time.Millisecond)), nil)
		_, err = br.Peek(1)
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() || ingress.Load() != 0 {
			t.Fatalf("buffering mismatch before body: ingress=%d, err=%v", ingress.Load(), err)
		}
		mustError(t, c.SetReadDeadline(time.Now().Add(4*time.Second)), nil)
		_, err = io.WriteString(c, preBodyJSON)
		mustError(t, err, nil)
		nginxFixtureResponse(t, br, 401, "invalid_member_key")
		if ingress.Load() != 1 || appReads.Load() != 0 || posts.Load() != 0 {
			t.Fatal("buffered upload incorrectly became a Go application body read/dispatch")
		}
	})

	client := &http.Client{
		Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true},
		Timeout: 7 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(client.CloseIdleConnections)
	post := func(t *testing.T, body string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, "http://"+edge+nginxAdmissionPath, strings.NewReader(body))
		mustError(t, err, nil)
		req.Header.Set("Authorization", "Bearer "+nginxFixtureMemberKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		mustError(t, err, nil)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}
	count := func(t *testing.T, want int) {
		t.Helper()
		var got int
		err := state.state.db.QueryRowContext(ctx, "SELECT count(*) FROM requests WHERE id<>'prior'").Scan(&got)
		if err != nil || got != want {
			t.Fatalf("ledger row count: got=%d want=%d err=%v", got, want, err)
		}
	}
	t.Run("real_1500_budget_boundary_rejects_1654", func(t *testing.T) {
		resp := post(t, strings.TrimSuffix(preBodyJSON, "}")+`,"stream_options":{"include_usage":false}}`)
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil || resp.StatusCode != 429 || !strings.Contains(string(body), "member_budget_exhausted") ||
			strings.Contains(string(body), "[DONE]") || ingress.Load() != 2 || appReads.Load() == 0 || posts.Load() != 0 {
			t.Fatalf("budget rejection: HTTP %d, body %q, %v, posts=%d", resp.StatusCode, body, err, posts.Load())
		}
		count(t, 0)
	})
	// Don't let a failing prerequisite produce misleading follow-on counts.
	if t.Failed() {
		return
	}
	t.Run("unbuffered_sse_one_dispatch_and_one_settlement", func(t *testing.T) {
		resp := post(t, preBodyJSON)
		defer releaseStream()
		if resp.StatusCode != 200 || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
			t.Fatalf("wrong SSE response headers: %d %q", resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		buffer := bufio.NewReader(io.LimitReader(resp.Body, 8192))
		first, err := buffer.ReadString('\n')
		if err != nil || !strings.Contains(first, "synthetic result") {
			t.Fatalf("first SSE data arrived only after upstream terminal gate or not at all: %q %v", first, err)
		}
		releaseStream()
		rest, err := io.ReadAll(buffer)
		if err != nil || strings.Count(string(rest), "data: [DONE]") != 1 ||
			strings.Contains(string(rest), "prompt_tokens") || posts.Load() != 1 || ingress.Load() != 3 {
			t.Fatalf("wire outcome mismatch: %q err=%v ingress=%d upstream=%d", rest, err, ingress.Load(), posts.Load())
		}
		count(t, 1)
		var status string
		var hold, debit int64
		err = state.state.db.QueryRowContext(ctx, "SELECT reserved,consumed,status FROM requests WHERE member_id='member-x'").Scan(&hold, &debit, &status)
		if err != nil || hold != 1367 || debit != 394 || status != "settled" {
			t.Fatalf("want hold=1367 debit=394 settled, got %d/%d/%s/%v", hold, debit, status, err)
		}
	})
}
