//go:build linux

package stateproof

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"net"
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

	"github.com/Kiva007/KivaStep/go-gateway/audio/audiochat"
	"github.com/Kiva007/KivaStep/go-gateway/audio/realtime"
	"github.com/Kiva007/KivaStep/go-gateway/probe"
)

const fixtureAudioChatComplete = "{" +
	"\"id\":\"fixture-assembled-audio\",\"model\":\"stepaudio-2.5-chat\"," +
	"\"choices\":[{\"message\":{\"content\":\"fixture-audio-result\"}}]," +
	"\"usage\":{\"prompt_tokens\":143,\"completion_tokens\":7,\"total_tokens\":150,\"cached_tokens\":0}}"

func TestSyntheticGatewayAudioChatRealtimeDrain(t *testing.T) {
	testGatewayAudioChatRealtimeDrain(t, "", false)
}

func testGatewayAudioChatRealtimeDrain(t *testing.T, exe string, deployment bool, installedOption ...bool) {
	installed := len(installedOption) > 0 && installedOption[0]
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
	witness, err := openSynthetic(ctx, dir, defaultBusy, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := witness.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE members SET budget=100000,concurrency_limit=1 WHERE id IN ('member-a','member-x')"); err != nil {
		t.Fatal(err)
	}
	if installed {
		if _, err := tx.ExecContext(ctx, "UPDATE member_keys SET key_budget=NULL WHERE id='key-a'"); err != nil {
			t.Fatal(err)
		}
		writeInstalledTestCredentials(t, dir, FixtureProviderKey, "fixture-admin-RealtimeOperator42")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	mp3 := make([]byte, 288)
	copy(mp3, []byte{0xff, 0xf3, 0x88, 0})
	raw := fmt.Sprintf(`{"model":"stepaudio-2.5-chat","max_completion_tokens":32,"messages":[{"role":"user","content":[{"type":"input_audio","input_audio":{"format":"mp3","data":"%s"}}]}]}`,
		base64.StdEncoding.EncodeToString(mp3))
	plan, err := audiochat.Prepare([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	pcm := fmt.Sprintf(`{"type":"input_audio_buffer.append","audio":%q}`, base64.StdEncoding.EncodeToString(make([]byte, 336384)))

	var probeGets, audioPosts, upgrades, creates, extra atomic.Int64
	releaseOrigin := make(chan struct{})
	originDone := make(chan struct{})
	var unblock sync.Once
	resume := func() { unblock.Do(func() { close(releaseOrigin) }) }
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+FixtureProviderKey {
			t.Error("wrong synthetic token at mock")
			w.WriteHeader(401)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == probe.UsagePath:
			n := probeGets.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"schema_version":1,"scope":"personal_account","observed_at_ms":%d,"quota":{"state":"known","allowed":true,"credit_buckets":[{"type":"daily","total":"100000","remaining":"%d"}]}}`, n, 100000-n)
		case r.Method == http.MethodPost && r.URL.Path == audiochat.StepPlanPath:
			call := audioPosts.Add(1)
			if probeGets.Load() != call*2-1 {
				t.Error("Audio Chat model POST was not between its pre/post probes")
			}
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != string(plan.Wire) {
				t.Errorf("unexpected Audio Chat wire: %v", err)
				w.WriteHeader(400)
				return
			}
			var phase string
			err = witness.db.QueryRowContext(ctx, `SELECT d.phase FROM go_dispatch d JOIN requests r ON r.id=d.request_id
WHERE r.model=? AND r.status='inflight'`, audiochat.Model).Scan(&phase)
			if err != nil || phase != "send_intent" {
				t.Errorf("Audio Chat reached origin before durable arm: %q %v", phase, err)
			}
			w.Header().Set("Content-Type", "application/json")
			switch call {
			case 1:
				_, _ = io.WriteString(w, fixtureAudioChatComplete)
			case 2:
				_, _ = io.WriteString(w, "{\"usage\":")
			default:
				t.Error("unexpected Audio Chat replay")
			}
		case r.Method == http.MethodGet && r.RequestURI == "/step_plan/v1/realtime?model="+realtime.Model:
			if upgrades.Add(1) != 1 {
				t.Error("unexpected Realtime upgrade/replay")
				w.WriteHeader(400)
				return
			}
			defer close(originDone)
			accept, ok := rtUpgradeHeader(r)
			if !ok {
				t.Error("missing mock Realtime upgrade headers")
				w.WriteHeader(400)
				return
			}
			conn, rw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
			if _, err = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept); err != nil {
				t.Error(err)
				return
			}
			if err = rw.Flush(); err != nil {
				t.Error(err)
				return
			}
			peer := realtime.NewFixturePeer(conn, rw.Reader, false)
			if err = peer.WriteFixtureText([]byte(rtOpened)); err != nil {
				t.Error(err)
				return
			}
			for i, want := range []string{rtInit, pcm, rtCommit, rtCreate} {
				data, err := peer.ReadFixtureText()
				if err != nil || string(data) != want {
					t.Errorf("wrong Realtime origin message %d: %v", i, err)
					return
				}
				if i == 1 {
					var phase string
					err := witness.db.QueryRowContext(ctx, `SELECT d.phase FROM go_dispatch d JOIN requests r ON r.id=d.request_id
WHERE r.model=? AND r.status='inflight'`, realtime.Model).Scan(&phase)
					if err != nil || phase != "send_intent" {
						t.Errorf("Realtime audio escaped before durable arm: %q %v", phase, err)
					}
				}
			}
			creates.Add(1)
			if err = peer.WriteFixtureText([]byte(rtAudioDone)); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-releaseOrigin:
			case <-ctx.Done():
				t.Error("blocked Realtime origin did not resume")
				return
			}
			if err = peer.WriteFixtureText([]byte(rtFinish)); err != nil {
				t.Error(err)
				return
			}
			if _, err = peer.ReadFixtureText(); err == nil {
				extra.Add(1)
				t.Error("Realtime extra terminal/client event reached upstream")
			}
		default:
			t.Errorf("unexpected assembling mock request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer origin.Close()
	defer resume()
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: origin.Certificate().Raw})
	if err := os.WriteFile(filepath.Join(dir, fixtureCertificate), certificate, 0o600); err != nil {
		t.Fatal(err)
	}

	start := func(extra ...string) *exec.Cmd {
		args := []string{"-state-dir", dir, "-mock", strings.TrimPrefix(origin.URL, "https://")}
		if installed { args = append(args, "-installed") }
		return gatewayTestCommand(t, ctx, exe, deployment, append(args, extra...)...)
	}
	cmd := start("-audio-chat", "-realtime")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	ready := make(chan string, 1)
	exited := make(chan error, 1)
	go func() {
		reader := bufio.NewReader(out)
		first, _ := reader.ReadString('\n')
		ready <- strings.TrimSpace(first)
		_, _ = io.Copy(io.Discard, reader)
		exited <- cmd.Wait()
		close(exited)
	}()
	var host string
	select {
	case line := <-ready:
		host, _ = strings.CutPrefix(line, "READY http://")
		if !strings.HasPrefix(host, "127.0.0.1:") {
			t.Fatalf("fixture did not boot: %q", line)
		}
	case <-ctx.Done():
		t.Fatal("fixture readiness deadline")
	}
	base := "http://" + host
	client := &http.Client{Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}, Timeout: 4 * time.Second}
	request := func(method, path, body, key string, upgrade bool) assemblyResponse {
		req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(body))
		if err != nil {
			return assemblyResponse{err: err}
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		if upgrade {
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Upgrade", "websocket")
			req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
			req.Header.Set("Sec-WebSocket-Version", "13")
		}
		res, err := client.Do(req)
		if err != nil {
			return assemblyResponse{err: err}
		}
		defer res.Body.Close()
		if res.StatusCode == 101 {
			return assemblyResponse{status: 101}
		}
		data, err := io.ReadAll(res.Body)
		return assemblyResponse{status: res.StatusCode, body: string(data), err: err}
	}
	want := func(got assemblyResponse, status int, substring string) {
		t.Helper()
		if got.err != nil || got.status != status || !strings.Contains(got.body, substring) {
			t.Fatalf("HTTP status=%d wanted=%d contains=%q body=%q err=%v", got.status, status, substring, got.body, got.err)
		}
	}
	realtimePath := "/step_plan/v1/realtime?model=" + realtime.Model
	const member = "ksm_fixture_b"
	realtimeKey, realtimeKeyRow := member, "key-b"
	if installed { realtimeKey, realtimeKeyRow = "ksm_fixture_a", "key-a" }

	want(request("POST", audiochat.StepPlanPath, raw, "ksm_fixture_x", false), 403, "audio_member_not_enabled")
	want(request("GET", realtimePath, "", "ksm_fixture_x", true), 401, "")
	if probeGets.Load() != 0 || audioPosts.Load() != 0 || upgrades.Load() != 0 {
		t.Fatal("rejected audio traffic reached TLS mock")
	}
	want(request("POST", audiochat.StepPlanPath, raw, member, false), 200, "fixture-audio-result")
	var charged, missing int
	if err := witness.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM requests WHERE model=? AND status='settled' AND consumed=2083 AND probe_status='ok' AND probe_delta=1", audiochat.Model).Scan(&charged); err != nil || charged != 1 {
		t.Fatalf("Audio Chat success preceded or lacked exactly one settlement: %d %v", charged, err)
	}
	want(request("POST", audiochat.Route, raw, member, false), 502, "upstream_unavailable")
	if err := witness.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM requests WHERE model=? AND status='unknown' AND consumed IS NULL AND probe_status='ok' AND probe_delta=1", audiochat.Model).Scan(&missing); err != nil || missing != 1 {
		t.Fatalf("Audio Chat truncated response was replayed or priced: %d %v", missing, err)
	}

	conn, err := net.DialTimeout("tcp4", host, 4*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(13 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n", realtimePath, host, realtimeKey); err != nil {
		t.Fatal(err)
	}
	peer := rtCheckUpgrade(t, conn)
	if err := peer.WriteFixtureText([]byte(rtInit)); err != nil {
		t.Fatal(err)
	}
	read := func(expected string) {
		t.Helper()
		if frame, err := peer.ReadFixtureText(); err != nil || !strings.Contains(string(frame), expected) {
			t.Fatalf("expected downstream Realtime frame %q, got %q / %v", expected, frame, err)
		}
	}
	read(rtOpened)
	for _, frame := range []string{pcm, rtCommit, rtCreate} {
		if err := peer.WriteFixtureText([]byte(frame)); err != nil {
			t.Fatal(err)
		}
	}
	read(rtAudioDone)
	want(request("POST", audiochat.StepPlanPath, raw, member, false), 429, "concurrency_limit_exceeded")
	if audioPosts.Load() != 2 {
		t.Fatalf("Realtime slot did not reject Audio Chat before dispatch: %d POSTs", audioPosts.Load())
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	stopIngress := time.Now().Add(3 * time.Second)
	for {
		result := request("GET", "/healthz", "", "", false)
		if result.err != nil || result.status == 503 {
			break
		}
		if time.Now().After(stopIngress) {
			t.Fatal("SIGTERM did not stop new ingress")
		}
		time.Sleep(10 * time.Millisecond)
	}
	blocked := request("GET", realtimePath, "", member, true)
	if blocked.status == 101 || blocked.err == nil && blocked.status != 503 {
		t.Fatalf("new WebSocket not gated: %d %v", blocked.status, blocked.err)
	}
	select {
	case err := <-exited:
		t.Fatalf("process exited while hijacked Realtime was still active: %v", err)
	default:
	}
	if data, err := start().CombinedOutput(); err == nil || !strings.Contains(string(data), "writer already active") {
		t.Fatalf("writer released during active Realtime drain: %v %q", err, data)
	}

	resume()
	read(rtFinish)
	var realtimeRows, finalized int
	if err := witness.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM requests WHERE model=? AND key_id=? AND status='settled' AND consumed=1507", realtime.Model, realtimeKeyRow).Scan(&realtimeRows); err != nil || realtimeRows != 1 {
		t.Fatalf("Realtime terminal preceded or lacked exactly one settlement: %d %v", realtimeRows, err)
	}
	read("\"credits\":1507")
	// An extra client create after terminal cannot reach the mock. The
	// write may already see EOF, depending on close ordering.
	_ = peer.WriteFixtureText([]byte(rtCreate))
	if data, err := peer.ReadFixtureText(); err == nil {
		t.Fatalf("unexpected second Realtime frame: %q", data)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("graceful Realtime drain: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("gateway did not exit after the WebSocket completed")
	}
	select {
	case <-originDone:
	case <-ctx.Done():
		t.Fatal("origin did not close")
	}
	if err := witness.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM go_dispatch WHERE phase='finalized'").Scan(&finalized); err != nil ||
		finalized != 3 || creates.Load() != 1 || upgrades.Load() != 1 || audioPosts.Load() != 2 || probeGets.Load() != 4 || extra.Load() != 0 {
		t.Fatalf("unexpected attempts: Audio POST=%d, WS upgrade=%d create=%d replay=%d ledger final=%d %v",
			audioPosts.Load(), upgrades.Load(), creates.Load(), extra.Load(), finalized, err)
	}
}
