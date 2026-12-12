//go:build linux

package stateproof

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type memberInfoHTTPResult struct {
	status int
	head   http.Header
	json   any
}

func TestSyntheticGatewayMemberInfoPythonParity(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("fixture executable refuses root")
	}
	legacyFixture := os.Getenv("KIVASTEP_LEGACY_LEDGER_FIXTURE")
	if legacyFixture == "" {
		t.Skip("requires pinned Python gateway checkout")
	}
	legacy := filepath.Join(filepath.Dir(legacyFixture), "gateway.py")
	legacySource, err := os.ReadFile(legacy)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(legacySource)) != legacyGatewayHash {
		t.Fatalf("pinned Python executable mismatch: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	exe := filepath.Join(t.TempDir(), "kivastep-go-fixture")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", exe, "./cmd/kivastep-go-fixture").CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, out)
	}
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
	now := time.Now().In(l.shTZ)
	month, previous, at := now.Format("2006-01"), now.AddDate(0, -1, -now.Day()+1).Format("2006-01"), now.UTC().Format(time.RFC3339)
	execRows := func(q string, args ...any) {
		t.Helper()
		tx, err := l.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	execRows("UPDATE members SET login='member-a-login', concurrency_limit=3 WHERE id='member-a'")
	execRows("UPDATE member_keys SET label='a-own-key',key_used_carry=11,key_used_carry_period=? WHERE id='key-b'", month)
	execRows("UPDATE member_keys SET label='a-old-carry',key_used_carry=99,key_used_carry_period=?,enabled=0 WHERE id='key-a'", previous)
	execRows("UPDATE member_keys SET label='x-private-key',key_budget=999 WHERE id='key-x'")
	insert := `INSERT INTO requests(id,member_id,period,model,reserved,consumed,status,at,credits,key_id,key_mask,client)
VALUES(?,?,?,'step-5',?,?,?,?,?,?,?,?)`
	aKeyMask, xKeyMask := hash("ksm_fixture_b")[:8], hash("ksm_fixture_x")[:8]
	for i := 0; i < 34; i++ {
		execRows(insert, fmt.Sprintf("a-old-%02d", i), "member-a", previous, 1, nil, "released", at, nil, nil, nil, "fixture-history")
	}
	execRows(insert, "a-paid", "member-a", month, 390, 394, "settled", at, 393.75, "key-b", aKeyMask, "a-observed")
	execRows("INSERT INTO request_cache(request_id,cached_input_tokens) VALUES ('a-paid',3)")
	execRows(insert, "a-held", "member-a", month, 23, nil, "unknown", at, nil, "key-b", aKeyMask, "a-unknown")
	execRows(insert, "x-paid", "member-x", month, 19, 17, "settled", at, 16.5, "key-x", xKeyMask, "x-private-row")

	var mockRequests atomic.Int32
	spy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mockRequests.Add(1)
		w.WriteHeader(503)
	})
	origin := httptest.NewTLSServer(spy)
	defer origin.Close()
	pythonProxy := httptest.NewServer(spy)
	defer pythonProxy.Close()
	admin, key, ready := filepath.Join(dir, "member-info-admin"), filepath.Join(dir, "member-info-upstream"), filepath.Join(dir, "member-info-ready")
	for p, v := range map[string][]byte{
		admin: []byte(FixtureAdminPassword + "\n"), key: []byte(FixtureProviderKey + "\n"),
		filepath.Join(dir, fixtureCertificate): pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: origin.Certificate().Raw}),
	} {
		if err = os.WriteFile(p, v, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	start := func(python bool) (string, func()) {
		t.Helper()
		var cmd *exec.Cmd
		if python {
			cmd = exec.CommandContext(ctx, "python3", "-B", legacy, "--port", "0", "--state", filepath.Join(dir, "state.sqlite"),
				"--upstream-key-file", key, "--admin-password-file", admin, "--key-encryption-file", filepath.Join(dir, "synthetic-aead-key"), "--ready-file", ready)
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "LANG=C.UTF-8", "TZ=UTC", "PYTHONDONTWRITEBYTECODE=1",
				"PYTHONPATH=" + filepath.Dir(legacy), "http_proxy=" + pythonProxy.URL, "https_proxy=" + pythonProxy.URL}
		} else {
			cmd = exec.CommandContext(ctx, exe, "-state-dir", dir, "-mock", strings.TrimPrefix(origin.URL, "https://"))
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = os.Stderr
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		ended := make(chan error, 1)
		goReady := make(chan string, 1)
		go func() {
			if !python {
				r := bufio.NewReader(stdout)
				line, _ := r.ReadString('\n')
				goReady <- strings.TrimSpace(line)
				_, _ = io.Copy(io.Discard, r)
			} else {
				_, _ = io.Copy(io.Discard, stdout)
			}
			ended <- cmd.Wait()
		}()
		stop := func() {
			t.Helper()
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-ended:
				if python {
					e, ok := err.(*exec.ExitError)
					if !ok || e.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
						t.Fatalf("pinned Python exit: %v", err)
					}
				} else if err != nil {
					t.Fatalf("Go graceful exit: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("gateway didn't stop")
			}
		}
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case line := <-goReady:
				base, ok := strings.CutPrefix(line, "READY ")
				if !ok || !strings.HasPrefix(base, "http://127.0.0.1:") {
					t.Fatalf("invalid Go fixture READY: %q", line)
				}
				return base, stop
			case <-tick.C:
				if python {
					if raw, e := os.ReadFile(ready); e == nil {
						port := strings.TrimSpace(string(raw))
						if n, e := strconv.Atoi(port); e == nil && n > 0 && n <= 65535 {
							return "http://127.0.0.1:" + port, stop
						}
					}
				}
			case err := <-ended:
				t.Fatalf("gateway exited before readiness: %v", err)
			case <-ctx.Done():
				t.Fatal("gateway readiness timed out")
			}
		}
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}
	get := func(base, path, auth, api, host string) memberInfoHTTPResult {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", auth)
		req.Header.Set("X-Api-Key", api)
		if host != "" {
			req.Host = host
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var result any
		dec := json.NewDecoder(resp.Body)
		if err = dec.Decode(&result); err != nil {
			t.Fatal(err)
		}
		if dec.Decode(new(any)) != io.EOF {
			t.Fatal("unexpected trailing value")
		}
		if resp.Header.Get("Content-Type") != "application/json" || resp.Header.Get("Cache-Control") != "no-store" ||
			resp.Header.Get("X-Content-Type-Options") != "nosniff" || resp.Header.Get("WWW-Authenticate") != "" {
			t.Fatalf("API JSON response headers did not match pinned Python contract: %v", resp.Header)
		}
		return memberInfoHTTPResult{resp.StatusCode, resp.Header, result}
	}
	snapshot := func() []byte {
		t.Helper()
		c, e := l.db.connect(ctx)
		if e != nil {
			t.Fatal(e)
		}
		defer c.close()
		all := [][]map[string]any{}
		for _, q := range []string{
			"SELECT * FROM members ORDER BY id", "SELECT * FROM member_keys ORDER BY id",
			"SELECT * FROM requests ORDER BY id", "SELECT * FROM request_cache ORDER BY request_id",
			"SELECT * FROM audit ORDER BY rowid",
		} {
			rows, err := fixtureMemberRows(ctx, c, q)
			if err != nil {
				t.Fatal(err)
			}
			all = append(all, rows)
		}
		b, err := json.Marshal(all)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	assertNoChanges := func(before []byte) {
		t.Helper()
		if !reflect.DeepEqual(before, snapshot()) || mockRequests.Load() != 0 {
			t.Fatalf("member info changed ledger or touched synthetic network: requests=%d", mockRequests.Load())
		}
	}
	const a = "Bearer ksm_fixture_b"
	const x = "Bearer ksm_fixture_x"
	cases := []struct {
		name, path, auth, api, host string
		status                      int
	}{
		{"models-a", "/v1/models", a, "", "", 200},
		{"models-x", "/v1/models", x, "", "", 200},
		{"usage-a", "/v1/usage?member_id=member-x&period=1900-01", a, "ksm_fixture_x", "", 200},
		{"usage-x", "/v1/usage?member_id=member-a", x, "", "", 200},
		{"models-empty", "/v1/models", "", "", "", 401},
		{"usage-no-bearer", "/v1/usage", "", "ksm_fixture_b", "", 401},
		{"usage-basic", "/v1/usage", "Basic abc", "", "", 401},
		{"usage-lowercase", "/v1/usage", "bearer ksm_fixture_b", "", "", 401},
		{"models-disabled-key", "/v1/models", "Bearer ksm_fixture_a", "", "", 401},
		{"usage-disabled-member", "/v1/usage", "Bearer ksm_fixture_disabled", "", "", 401},
		{"models-deleted", "/v1/models", "Bearer ksm_fixture_deleted", "", "", 401},
		{"models-bad-bearer-with-valid-x-key", "/v1/models", "Bearer ksm_invalid", "ksm_fixture_b", "", 401},
		{"usage-foreign-host-before-auth", "/v1/usage", "", "", "not-loopback.invalid", 403},
	}
	before := snapshot()
	python, stopPython := start(true)
	want := map[string]memberInfoHTTPResult{}
	for _, tc := range cases {
		result := get(python, tc.path, tc.auth, tc.api, tc.host)
		if result.status != tc.status {
			t.Fatalf("pinned Python case %s status=%d", tc.name, result.status)
		}
		want[tc.name] = result
	}
	assertNoChanges(before)
	stopPython()
	goAddr, stopGo := start(false)
	for _, tc := range cases {
		for _, prefix := range []string{"", "/step_plan"} {
			result := get(goAddr, prefix+tc.path, tc.auth, tc.api, tc.host)
			expected := want[tc.name]
			if result.status != expected.status || !reflect.DeepEqual(result.json, expected.json) ||
				result.head.Get("Content-Security-Policy") != expected.head.Get("Content-Security-Policy") {
				got, _ := json.Marshal(result.json)
				wantJSON, _ := json.Marshal(expected.json)
				t.Fatalf("case %s %s status %d (%d), JSON match=%t\n got: %s\nwant: %s", tc.name, prefix, result.status, expected.status, reflect.DeepEqual(result.json, expected.json), got, wantJSON)
			}
		}
	}
	overview := want["usage-a"].json.(map[string]any)
	member := overview["members"].([]any)[0].(map[string]any)
	recent := overview["recent"].([]any)
	if overview["period"] != month || len(recent) != 30 || member["id"] != "member-a" ||
		member["consumed"] != float64(394) || member["held_unknown"] != float64(23) || member["credits_consumed"] != 393.75 ||
		!strings.HasPrefix(recent[29].(map[string]any)["id"].(string), "a-old-") {
		t.Fatal("normal usage failed to cover month/held/credit/30-row semantics")
	}
	keyUsed := func(usage map[string]any, id string) any {
		t.Helper()
		for _, row := range usage["keys"].([]any) {
			k := row.(map[string]any)
			if k["id"] == id {
				return k["key_used"]
			}
		}
		t.Fatalf("no key %s", id)
		return nil
	}
	if keyUsed(overview, "key-b") != float64(428) || keyUsed(overview, "key-a") != float64(0) {
		t.Fatal("current-month carry or prior-month exclusion not verified")
	}
	assertNoChanges(before)
	stopGo()

	// Inconsistent joins are an intentional difference from the legacy
	// query: these synthetic rows cannot reference another member's Key.
	execRows("UPDATE requests SET key_id='key-x',key_mask=? WHERE id='a-held'", xKeyMask)
	execRows(insert, "x-cross-key", "member-x", month, 99, 99, "settled", at, 99, "key-b", aKeyMask, "x-own-crosskey-row")
	execRows("INSERT INTO member_keys(id,member_id,key_hash,label,enabled,created_at,key_budget) VALUES ('collision','member-x',?,'foreign-prefix-collision',1,?,777)", aKeyMask+strings.Repeat("0", 56), at)
	execRows(insert, "a-legacy-mask", "member-a", previous, 1, nil, "released", at, nil, nil, aKeyMask, "historical-own-mask")
	execRows(insert, "a-foreign-mask", "member-a", previous, 1, nil, "released", at, nil, nil, xKeyMask, "historical-foreign-mask")
	before = snapshot()
	goAddr, stopGo = start(false)
	infoA := get(goAddr, "/step_plan/v1/usage", a, "", "").json.(map[string]any)
	infoX := get(goAddr, "/step_plan/v1/usage", x, "", "").json.(map[string]any)
	rowByID := func(usage map[string]any, id string) map[string]any {
		t.Helper()
		for _, raw := range usage["recent"].([]any) {
			row := raw.(map[string]any)
			if row["id"] == id {
				return row
			}
		}
		t.Fatalf("no recent row %s", id)
		return nil
	}
	for _, row := range []map[string]any{rowByID(infoA, "a-held"), rowByID(infoX, "x-cross-key"), rowByID(infoA, "a-foreign-mask")} {
		if row["key_name"] != nil || row["key_budget"] != nil || row["key_mask"] != nil {
			t.Fatal("foreign Key attribution was exposed")
		}
	}
	if rowByID(infoA, "a-legacy-mask")["key_name"] != "a-own-key" ||
		keyUsed(infoA, "key-b") != float64(405) || keyUsed(infoX, "key-x") != float64(17) {
		t.Fatal("cross-tenant Key use or colliding name changed own usage")
	}
	raw, _ := json.Marshal(infoA)
	if strings.Contains(string(raw), "x-private") || strings.Contains(string(raw), "foreign-prefix-collision") || strings.Contains(string(raw), "ksm_fixture") {
		t.Fatal("API returned a foreign identity or key material")
	}
	assertNoChanges(before)
	stopGo()
}
