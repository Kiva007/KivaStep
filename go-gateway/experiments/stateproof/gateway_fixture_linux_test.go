//go:build linux

package stateproof

import (
	"bufio"
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/probe"
)

type assemblyResponse struct {
	status int
	body   string
	err    error
}

func TestSyntheticGatewayExecutable(t *testing.T) {
	testGatewayExecutable(t, "", false)
}

func testGatewayExecutable(t *testing.T, exe string, deployment bool, useProvisioning ...bool) {
	provisioned := len(useProvisioning) == 1 && useProvisioning[0]
	provider, admin := FixtureProviderKey, FixtureAdminPassword
	if provisioned {
		provider, admin = rotatedFixtureProviderKey, "fixture-admin-SeparatePassword42"
	}
	if os.Geteuid() == 0 {
		t.Skip("fixture executable refuses root")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Second)
	defer cancel()
	exe = useGatewayTestBinary(t, ctx, exe)
	dir, err := os.MkdirTemp("/tmp", fixtureTempPrefix)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	oracle(t, "seed", dir)
	l, err := openSynthetic(ctx, dir, defaultBusy, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "UPDATE members SET budget=200000,concurrency_limit=1 WHERE id='member-a'"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	dbBefore, err := os.Stat(filepath.Join(dir, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}

	var gets, chatPOST, messagePOST, asrPOST, ttsPOST atomic.Int64
	entered := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	resume := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	var once [2]sync.Once
	unblock := func(i int) { once[i].Do(func() { close(resume[i]) }) }
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+provider {
			t.Error("mock saw wrong upstream authorization")
			w.WriteHeader(401)
			return
		}
		if r.Method == "GET" && r.URL.Path == probe.UsagePath {
			i := gets.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"schema_version":1,"scope":"personal_account","observed_at_ms":%d,"quota":{"state":"known","allowed":true,"credit_buckets":[{"type":"daily","total":"100000","remaining":"%d"}]}}`, i, 100000-i)
			return
		}
		if r.Method != "POST" {
			t.Errorf("unexpected mock request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(405)
			return
		}
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		switch r.URL.Path {
		case wireChat:
			i := chatPOST.Add(1) - 1
			if i < 0 || i > 1 {
				t.Error("chat replay")
				w.WriteHeader(400)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, wireChatStart)
			w.(http.Flusher).Flush()
			close(entered[i])
			select {
			case <-resume[i]:
			case <-r.Context().Done():
				t.Error("admitted chat was cut off")
				return
			}
			_, _ = io.WriteString(w, wireChatEnd)
		case messagePath:
			messagePOST.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, messageStart+messageDelta+messageStop)
		case asr.StepPlanPath:
			asrPOST.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, audioASRDelta+audioASRDone)
		case tts.StepPlanPath:
			ttsPOST.Add(1)
			w.Header().Set("Content-Type", "audio/mpeg")
			_, _ = io.WriteString(w, audioTTSAudio)
		default:
			t.Errorf("unexpected mock POST %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer origin.Close()
	defer unblock(0)
	defer unblock(1)
	pemFile := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: origin.Certificate().Raw})
	if err = os.WriteFile(filepath.Join(dir, fixtureCertificate), pemFile, 0o600); err != nil {
		t.Fatal(err)
	}
	mock := strings.TrimPrefix(origin.URL, "https://")
	cli := func(extra ...string) *exec.Cmd {
		args := []string{"-state-dir", dir, "-mock", mock}
		if provisioned {
			args = append(args, "-provisioned")
		}
		return gatewayTestCommand(t, ctx, exe, deployment, append(args, extra...)...)
	}
	for _, extra := range [][]string{{"-listen", "0.0.0.0:0"}, {"-mock", "127.0.0.1:0"}, {"-mock", "192.0.2.1:443"}, {"-state-dir", "/var/lib/kivastep"}} {
		if out, err := cli(extra...).CombinedOutput(); err == nil || strings.Contains(string(out), "READY") {
			t.Fatalf("unsafe fixture arguments accepted: %v %q", extra, out)
		}
	}
	if provisioned {
		refused := func() {
			t.Helper()
			if out, err := cli().CombinedOutput(); err == nil || !strings.Contains(string(out), errProvisioning.Error()) ||
				strings.Contains(string(out), "READY") {
				t.Fatalf("invalid credential files were not refused before readiness (err=%v)", err)
			}
		}
		refused()
		providerPath := filepath.Join(dir, provisionedProviderFile)
		for name, value := range map[string]string{
			provisionedProviderFile: provider+"\n",
			provisionedAdminFile: admin+"\n",
			provisionedCipherFile: "synthetic-key:"+strings.Repeat("aa",32)+"\n",
		} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chmod(providerPath, 0o644); err != nil {
			t.Fatal(err)
		}
		refused()
		if err := os.Chmod(providerPath, 0o600); err != nil {
			t.Fatal(err)
		}
		target := providerPath+".target"
		if err := os.Rename(providerPath,target); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target,providerPath); err != nil {
			t.Fatal(err)
		}
		refused()
		if err := os.Remove(providerPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(target,providerPath); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(providerPath, []byte("not-a-synthetic-fixture-provider-key"), 0o600); err != nil {
			t.Fatal(err)
		}
		refused()
		if err := os.WriteFile(providerPath, []byte(provider+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	start := func() (string, *exec.Cmd, <-chan error) {
		t.Helper()
		cmd := cli()
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		exited := make(chan error, 1)
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		ready := make(chan string, 1)
		go func() {
			line, _ := bufio.NewReader(out).ReadString('\n')
			ready <- strings.TrimSpace(line)
			_, _ = io.Copy(io.Discard, out)
			exited <- cmd.Wait()
			close(exited)
		}()
		select {
		case line := <-ready:
			addr, ok := strings.CutPrefix(line, "READY http://127.0.0.1:")
			if !ok || addr == "" {
				t.Fatalf("fixture not ready: %q", line)
			}
			return "http://127.0.0.1:" + addr, cmd, exited
		case <-ctx.Done():
			t.Fatal("fixture readiness deadline")
			return "", nil, nil
		}
	}
	base, cmd, exited := start()
	if out, err := cli().CombinedOutput(); err == nil || !strings.Contains(string(out), "writer already active") {
		t.Fatalf("second process should fail before serving: %v %q", err, out)
	}

	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}
	request := func(base, method, path, data, auth string) assemblyResponse {
		req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(data))
		if err != nil {
			return assemblyResponse{err: err}
		}
		if data != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if strings.HasPrefix(auth, "basic:") {
			req.SetBasicAuth("admin", strings.TrimPrefix(auth, "basic:"))
		} else if auth != "" {
			req.Header.Set("Authorization", "Bearer "+auth)
		}
		r, err := client.Do(req)
		if err != nil {
			return assemblyResponse{err: err}
		}
		defer r.Body.Close()
		body, err := io.ReadAll(r.Body)
		return assemblyResponse{r.StatusCode, string(body), err}
	}
	want := func(result assemblyResponse, code int, contains string) {
		t.Helper()
		if result.err != nil || result.status != code || !strings.Contains(result.body, contains) {
			t.Fatalf("HTTP status=%d expected=%d contains=%q body=%q err=%v", result.status, code, contains, result.body, result.err)
		}
	}
	waitEntered := func(i int) {
		t.Helper()
		select {
		case <-entered[i]:
		case <-ctx.Done():
			t.Fatalf("mock never received Chat %d", i)
		}
	}
	const key = "ksm_fixture_b"
	want(request(base, "GET", "/healthz", "", ""), 200, "synthetic-go-fixture")
	want(request(base, "GET", "/dashboard?view=logs", "", ""), 401, "panel_login_required")
	want(request(base, "GET", "/dashboard?view=logs", "", "basic:"+admin), 200, "使用日志")
	if provisioned {
		want(request(base, "GET", "/dashboard?view=logs", "", "basic:"+FixtureAdminPassword), 401, "panel_login_required")
	}
	want(request(base, "POST", messagePath, messageRequest, "not-a-fixture-key"), 401, "invalid_member_key")
	want(request(base, "POST", "/step_plan/v1/responses", messageRequest, key), 404, "404")
	want(request(base, "GET", "/step_plan/v1/realtime", "", ""), 404, "404")
	if gets.Load() != 0 || messagePOST.Load() != 0 {
		t.Fatal("rejected routes touched the mock")
	}

	first := make(chan assemblyResponse, 1)
	go func() { first <- request(base, "POST", wireChat, preBodyJSON, key) }()
	waitEntered(0)
	want(request(base, "POST", messagePath, messageRequest, key), 429, "concurrency_limit_exceeded")
	if messagePOST.Load() != 0 || gets.Load() != 1 {
		t.Fatal("shared slot rejection reached the mock")
	}
	unblock(0)
	want(<-first, 200, "[DONE]")
	want(request(base, "POST", messagePath, messageRequest, key), 200, "event: message_stop")
	want(request(base, "POST", asr.StepPlanPath, audioASRBody(112001), key), 200, "transcript.text.done")
	want(request(base, "POST", tts.StepPlanPath, audioTTSBody(1), key), 200, audioTTSAudio)

	second := make(chan assemblyResponse, 1)
	go func() { second <- request(base, "POST", wireChat, preBodyJSON, key) }()
	waitEntered(1)
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case early := <-exited:
		t.Fatalf("fixture stopped before admitted SSE finished: %v", early)
	case <-time.After(100 * time.Millisecond):
	}
	unblock(1)
	want(<-second, 200, "[DONE]")
	select {
	case result := <-exited:
		if result != nil {
			t.Fatalf("graceful shutdown: %v", result)
		}
	case <-ctx.Done():
		t.Fatal("fixture did not exit after draining")
	}
	newBase, restarted, restartExit := start()
	want(request(newBase, "GET", "/healthz", "", ""), 200, "synthetic-go-fixture")
	if err := restarted.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-restartExit; err != nil {
		t.Fatal(err)
	}

	var rows, settled, debited, tracked, probed int64
	err = l.db.QueryRowContext(ctx, `SELECT COUNT(*),SUM(CASE WHEN status='settled' THEN 1 ELSE 0 END),SUM(consumed),
(SELECT COUNT(*) FROM go_dispatch d JOIN requests q ON d.request_id=q.id WHERE q.id!='prior' AND d.phase='finalized'),
SUM(CASE WHEN probe_status='ok' AND probe_delta=1 THEN 1 ELSE 0 END) FROM requests WHERE id!='prior'`).
		Scan(&rows, &settled, &debited, &tracked, &probed)
	if err != nil || rows != 5 || settled != 5 || debited != 2554 || tracked != 5 || probed != 3 {
		t.Fatalf("reopen state rows=%d settled=%d debit=%d tracked=%d probed=%d err=%v", rows, settled, debited, tracked, probed, err)
	}
	if gets.Load() != 6 || chatPOST.Load() != 2 || messagePOST.Load() != 1 || asrPOST.Load() != 1 || ttsPOST.Load() != 1 {
		t.Fatalf("unexpected mock request counts GET=%d chat=%d Messages=%d ASR=%d TTS=%d", gets.Load(), chatPOST.Load(), messagePOST.Load(), asrPOST.Load(), ttsPOST.Load())
	}
	dbAfter, err := os.Stat(filepath.Join(dir, "state.sqlite"))
	if err != nil || !os.SameFile(dbBefore, dbAfter) {
		t.Fatalf("fixture did not reopen the current SQLite inode: %v", err)
	}
}
