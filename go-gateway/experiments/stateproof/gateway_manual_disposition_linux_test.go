//go:build linux

package stateproof

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func testGatewayManualDisposal(t *testing.T, ctx context.Context, exe string, useInstalled ...bool) {
	installed := len(useInstalled) == 1 && useInstalled[0]
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", fixtureTempPrefix)
	if err != nil { t.Fatal(err) }
	defer os.RemoveAll(dir)
	oracle(t, "seed", dir)
	l, err := openSynthetic(ctx, dir, defaultBusy, func() time.Time { return instant(firstMonth) })
	if err != nil { t.Fatal(err) }
	one := int64(1000)
	seedDisposalTimeout(t, l, true, &one, nil, validDisposalProbe())
	l.now = func() time.Time { return instant(disposalFixturePrior) }
	seedTrackedDispatch(t, l, dispatchProofArmed)
	if _, err = l.armDispatch(ctx, dispatchProofArmed); err != nil { t.Fatal(err) }
	const auditFaultID = "manual-release-audit-fault"
	reason := "no_frames_no_usage"
	seedDisposalTarget(t,l,auditFaultID,disposalFixturePrior, final{status:"unknown",reason:&reason})
	seedTx, err := l.db.BeginTx(ctx, nil)
	if err != nil { t.Fatal(err) }
	defer seedTx.Rollback()
	if _,err:=seedTx.ExecContext(ctx,"CREATE TRIGGER manual_audit_fail BEFORE INSERT ON audit WHEN NEW.action=\x27manual_release\x27 BEGIN SELECT RAISE(ABORT, \x27fixture\x27); END");err!=nil { t.Fatal(err) }
	if err := seedTx.Commit(); err != nil { t.Fatal(err) }
	var upstream atomic.Int64
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstream.Add(1); w.WriteHeader(500)
	}))
	defer origin.Close()
	admin := "fixture-admin-ManualOperator42"
	if installed {
		writeInstalledTestCredentials(t, dir, rotatedFixtureProviderKey, admin)
	}
	for name, data := range map[string][]byte{
		fixtureCertificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: origin.Certificate().Raw}),
		provisionedProviderFile: []byte(rotatedFixtureProviderKey+"\n"),
		provisionedAdminFile: []byte(admin+"\n"),
		provisionedCipherFile: []byte("synthetic-key:"+strings.Repeat("01",32)+"\n"),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil { t.Fatal(err) }
	}
	dbPath := filepath.Join(dir, "state.sqlite")
	before, err := os.Stat(dbPath)
	if err != nil { t.Fatal(err) }
	readHold := func() int64 {
		t.Helper()
		var hold int64
		if err := l.db.QueryRowContext(ctx, "SELECT reserved FROM requests WHERE id=?", dispatchProofArmed).Scan(&hold); err != nil {
			t.Fatal(err)
		}
		return hold
	}
	hold := readHold()
	mock := strings.TrimPrefix(origin.URL, "https://")
	start := func(enabled bool) (string, func()) {
		t.Helper()
		mode := "-provisioned"
		if installed { mode = "-installed" }
		args := []string{"-state-dir",dir,"-mock",mock,mode}
		if enabled { args = append(args, "-manual-disposition") }
		cmd := gatewayTestCommand(t, ctx, exe, true, args...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		if err != nil { t.Fatal(err) }
		if err := cmd.Start(); err != nil { t.Fatal(err) }
		stopped := false
		stop := func() {
			t.Helper()
			if stopped { return }
			stopped=true
			_ = cmd.Process.Signal(syscall.SIGTERM)
			_, _ = io.Copy(io.Discard,out)
			if err := cmd.Wait(); err != nil { t.Errorf("gateway stop: %v; %s",err,stderr.String()) }
		}
		t.Cleanup(stop)
		ready, err := bufio.NewReader(out).ReadString('\n')
		base, ok := strings.CutPrefix(strings.TrimSpace(ready),"READY http://127.0.0.1:")
		if err != nil || !ok || base == "" { stop(); t.Fatalf("gateway not ready: %v",err) }
		return "http://127.0.0.1:"+base, stop
	}
	base, stop := start(false)
	call := func(method, username, password, origin, form string) (int, map[string]any) {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, method, base+manualDisposalPath, strings.NewReader(form))
		if err != nil { t.Fatal(err) }
		if username != "" { r.SetBasicAuth(username,password) }
		if origin != "" { r.Header.Set("Origin",origin) }
		if form != "" { r.Header.Set("Content-Type","application/x-www-form-urlencoded") }
		tr := &http.Transport{DisableKeepAlives:true}
		defer tr.CloseIdleConnections()
		resp, err := (&http.Client{Transport:tr, Timeout: 5*time.Second}).Do(r)
		if err != nil { t.Fatal(err) }
		defer resp.Body.Close()
		res := map[string]any{}
		_ = json.NewDecoder(resp.Body).Decode(&res)
		return resp.StatusCode,res
	}
	if code,_ := call("GET","admin",admin,"",""); code != 404 { t.Fatalf("opt-out: %d",code) }
	stop()
	base, stop = start(true)
	getToken := func() string {
		t.Helper()
		code,obj:=call("GET","admin",admin,"","")
		token,_:=obj["csrf"].(string)
		if code!=200 || token=="" { t.Fatalf("operator challenge: %d",code) }
		return token
	}
	token:=getToken()
	form:=func(id,csrf string) string { return url.Values{"request_id":{id},"csrf":{csrf}}.Encode() }
	want:=func(code int, obj map[string]any, wantCode int, state string) {
		t.Helper()
		if code!=wantCode || (state!="" && obj["state"]!=state) { t.Fatalf("disposition got %d %v; want %d %s",code,obj,wantCode,state) }
	}
	for _, bad := range []struct{user, pass, origin, payload string; code int}{
		{"","",base,form(timeoutFixtureID,token),401},
		{"member-a","ksm_fixture_b",base,form(timeoutFixtureID,token),401},
		{"admin",admin,"http://invalid.example",form(timeoutFixtureID,token),403},
		{"admin",admin,base,form(timeoutFixtureID,"invalid"),403},
		{"admin",admin,base,form(timeoutFixtureID,token)+"&credits=42",400},
	} {
		code,obj:=call("POST",bad.user,bad.pass,bad.origin,bad.payload)
		want(code,obj,bad.code,"")
	}
	assertDisposalDB(t,l,"unknown",0,"manual_settle",0)
	code,obj:=call("POST","admin",admin,base,form(dispatchProofArmed,token))
	want(code,obj,409,"review")
	if obj["reason"]!="dispatch_outcome_unknown" { t.Fatalf("unexpected review: %v",obj) }
	requireDispatchState(t,l,dispatchProofArmed,"unknown",dispatchSendIntent,nil)
	if hold!=readHold() { t.Fatal("ambiguous hold changed") }
	// Fault-seeded before either process starts; the gateway is the only
	// writer while accepting requests.
	code,obj=call("POST","admin",admin,base,form(auditFaultID,token))
	want(code,obj,500,"")
	requireDispatchState(t,l,auditFaultID,"unknown","",nil)
	var releasedAudits int
	if err:=l.db.QueryRowContext(ctx,"SELECT count(*) FROM audit WHERE action='manual_release'").Scan(&releasedAudits);err!=nil || releasedAudits!=0 { t.Fatalf("rolled-back audit: %d %v",releasedAudits,err) }
	code,obj=call("POST","admin",admin,base,form(timeoutFixtureID,token))
	want(code,obj,200,"settled")
	if obj["credits"]!=float64(127) { t.Fatalf("unexpected settlement: %v",obj) }
	assertDisposalDB(t,l,"settled",127,"manual_settle",1)
	stop()
	base,stop=start(true)
	defer stop()
	code,obj=call("POST","admin",admin,base,form(timeoutFixtureID,getToken()))
	want(code,obj,200,"unchanged")
	assertDisposalDB(t,l,"settled",127,"manual_settle",1)
	requireDispatchState(t,l,dispatchProofArmed,"unknown",dispatchSendIntent,nil)
	after,err:=os.Stat(dbPath)
	if err!=nil || !os.SameFile(before,after) || upstream.Load()!=0 || hold!=readHold() {
		t.Fatalf("unexpected side effects: stat=%v upstream=%d",err,upstream.Load())
	}
}
