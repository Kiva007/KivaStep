package stateproof

import (
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

type panelActionTestFixture struct {
	db *ledger
	server *httptest.Server
	alice, bob string
	ak, bk issuedKey
}

func newPanelActionTestFixture(t *testing.T) panelActionTestFixture {
	t.Helper()
	state, _ := fixture(t)
	admin, err := newAdminProof(state, make([]byte, 32))
	if err != nil { t.Fatal(err) }
	panel, err := newSyntheticPanel(state, sha256.Sum256([]byte("admin:"+panelAdminTestPassword)))
	if err != nil { t.Fatal(err) }
	h, err := newSyntheticPanelActions(panel, admin)
	if err != nil { t.Fatal(err) }
	f := panelActionTestFixture{db: state, server: httptest.NewServer(h)}
	t.Cleanup(f.server.Close)
	ctx := context.Background()
	const name = "fixture:admin mutations"
	f.alice, f.ak, err = admin.memberCreate(ctx, principal{isAdmin: true},
		newMember{name: name+" <a>", login: "fixture-actions-alice", password: panelMemberTestPassword, budget: 80, concurrency: 2})
	if err != nil { t.Fatal(err) }
	f.bob, f.bk, err = admin.memberCreate(ctx, principal{isAdmin: true},
		newMember{name: name+" Bob", login: "fixture-actions-bob", password: panelMemberTestPassword, budget: 90, concurrency: 3})
	if err != nil { t.Fatal(err) }
	return f
}

func (f panelActionTestFixture) call(t *testing.T, method, path, user, body string, tweak func(*http.Request)) (int, http.Header, string) {
	t.Helper()
	client := *f.server.Client()
	client.Timeout = 8*time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	req, err := http.NewRequest(method, f.server.URL+path, strings.NewReader(body))
	if err != nil { t.Fatal(err) }
	if user != "" {
		pass := panelMemberTestPassword
		if user == "admin" { pass = panelAdminTestPassword }
		req.SetBasicAuth(user, pass)
	}
	if method == "POST" {
		req.Header.Set("Content-Type","application/x-www-form-urlencoded")
		req.Header.Set("Origin",f.server.URL)
	}
	if tweak != nil { tweak(req) }
	resp, err := client.Do(req)
	if err != nil { t.Fatal(err) }
	defer resp.Body.Close()
	page, err := io.ReadAll(resp.Body)
	if err != nil { t.Fatal(err) }
	for _, secret := range []string{f.ak.token, f.bk.token, hash(f.ak.token), hash(f.bk.token), panelAdminTestPassword, panelMemberTestPassword, "pbkdf2_sha256"} {
		if strings.Contains(string(page), secret) { t.Fatal("panel disclosed private credential material") }
	}
	return resp.StatusCode, resp.Header, string(page)
}

var panelActionTestToken = regexp.MustCompile(`name="csrf" value="([^"]+)"`)

func (f panelActionTestFixture) csrf(t *testing.T, user string) (string,string) {
	t.Helper()
	path := "/admin?view=keys&manage=1"
	if user == "admin" { path = "/admin?view=members" }
	code, headers, body := f.call(t, "GET", path, user, "", nil)
	match := panelActionTestToken.FindStringSubmatch(body)
	if code != 200 || len(match) != 2 || headers.Get("Cache-Control") != "no-store" ||
		!strings.Contains(headers.Get("Content-Security-Policy"),"form-action 'self'") {
		t.Fatalf("cannot read form: %d", code)
	}
	return match[1], body
}

func (f panelActionTestFixture) member(t *testing.T, id string, wantBudget, wantConcurrency int64, wantOn bool) {
	t.Helper()
	var b,c int64
	var on bool
	if err := f.db.db.QueryRowContext(context.Background(),"SELECT budget,concurrency_limit,enabled FROM members WHERE id=?",id).Scan(&b,&c,&on); err != nil || b != wantBudget || c != wantConcurrency || on != wantOn {
		t.Fatalf("member mismatch b=%d c=%d on=%t error=%v",b,c,on,err)
	}
}

func (f panelActionTestFixture) key(t *testing.T, id string, wantOn bool) {
	t.Helper()
	var on bool
	if err := f.db.db.QueryRowContext(context.Background(),"SELECT enabled FROM member_keys WHERE id=?",id).Scan(&on); err != nil || on != wantOn {
		t.Fatalf("key mismatch on=%t error=%v",on,err)
	}
}

func (f panelActionTestFixture) audit(t *testing.T, owner, action string, expected int) {
	t.Helper()
	var n int
	if err := f.db.db.QueryRowContext(context.Background(),"SELECT count(*) FROM audit WHERE member_id=? AND action=?",owner,action).Scan(&n); err != nil || n != expected {
		t.Fatalf("audit mismatch %d != %d: %v",n,expected,err)
	}
}

func TestSyntheticPanelHTTPAdminUpdateAndAuditRollback(t *testing.T) {
	f := newPanelActionTestFixture(t)
	csrf,body := f.csrf(t,"admin")
	if !strings.Contains(body,f.alice) || !strings.Contains(body,"&lt;a&gt;") || !strings.Contains(body,f.bob) { t.Fatal("admin form lost scoped/escaped metadata") }
	fields := url.Values{"csrf":{csrf},"action":{"update"},"member_id":{f.alice},"budget":{"1.025"},"budget_unit":{"K"},"concurrency_limit":{"5"},"enabled":{"0"}}
	code, h, _ := f.call(t,"POST","/admin/members","admin",fields.Encode(),nil)
	if code != 303 || h.Get("Location") != "/admin?view=members" || h.Get("Cache-Control") != "no-store" { t.Fatalf("update status %d", code) }
	f.member(t,f.alice,1025,5,false)
	f.member(t,f.bob,90,3,true)
	f.audit(t,f.alice,"update",1)
	ctx := context.Background()
	tx, err := f.db.db.BeginTx(ctx,nil)
	if err != nil { t.Fatal(err) }
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx,"CREATE TRIGGER fixture_stop_panel_audit BEFORE INSERT ON audit WHEN NEW.action='update' BEGIN SELECT RAISE(ABORT,'synthetic audit failure'); END"); err != nil { t.Fatal(err) }
	if err = tx.Commit(); err != nil { t.Fatal(err) }
	fields.Set("budget","2")
	fields.Set("enabled","1")
	code,h,body = f.call(t,"POST","/admin/members","admin",fields.Encode(),nil)
	if code != 500 || h.Get("Location") != "" || strings.Contains(body,"synthetic audit failure") { t.Fatalf("failure status %d", code) }
	f.member(t,f.alice,1025,5,false)
	f.audit(t,f.alice,"update",1)
}

func TestSyntheticPanelHTTPWriteGuardsAndMemberOwnership(t *testing.T) {
	f := newPanelActionTestFixture(t)
	adminToken, _ := f.csrf(t,"admin")
	aliceToken, body := f.csrf(t,"fixture-actions-alice")
	bobToken, _ := f.csrf(t,"fixture-actions-bob")
	if !strings.Contains(body,f.ak.id) || strings.Contains(body,f.bk.id) { t.Fatal("member form scope") }
	admin := url.Values{"csrf":{adminToken},"action":{"update"},"member_id":{f.alice},"budget":{"1.25"},"budget_unit":{"K"},"concurrency_limit":{"8"},"enabled":{"1"}}.Encode()
	revoke := func(token,id string) string { return url.Values{"csrf":{token},"action":{"revoke_key"},"key_id":{id}}.Encode() }
	for _, tc := range []struct{
		name,method,path,user,form string
		want int
		tweak func(*http.Request)
	}{
		{"method","GET","/admin/members","admin","",405,nil},
		{"member_not_admin","POST","/admin/members","fixture-actions-alice",admin,401,nil},
		{"api_key_not_basic_password","POST","/user/keys","fixture-actions-alice",revoke(aliceToken,f.ak.id),401,func(r *http.Request){r.SetBasicAuth("fixture-actions-alice", f.ak.token)}},
		{"admin_not_member","POST","/user/keys","admin",revoke(adminToken,f.ak.id),401,nil},
		{"origin_required","POST","/admin/members","admin",admin,403,func(r *http.Request){r.Header.Del("Origin")}},
		{"cross_origin","POST","/admin/members","admin",admin,403,func(r *http.Request){r.Header.Set("Origin","http://localhost:99")}},
		{"null_origin","POST","/admin/members","admin",admin,403,func(r *http.Request){r.Header.Set("Origin","null")}},
		{"multiple_origins","POST","/admin/members","admin",admin,403,func(r *http.Request){r.Header.Add("Origin",f.server.URL)}},
		{"forwarded_host","POST","/admin/members","admin",admin,403,func(r *http.Request){r.Header.Set("X-Forwarded-Host","api.kivaspace.com")}},
		{"host","POST","/admin/members","admin",admin,403,func(r *http.Request){r.Host="invalid.example"}},
		{"wrong_form_type","POST","/admin/members","admin",admin,415,func(r *http.Request){r.Header.Set("Content-Type","application/json")}},
		{"duplicate_csrf","POST","/admin/members","admin",admin+"&csrf="+url.QueryEscape(adminToken),400,nil},
		{"malformed_form","POST","/admin/members","admin",admin+"&broken",400,nil},
		{"sub_credit","POST","/admin/members","admin",strings.Replace(admin,"budget=1.25","budget=0.000001",1),400,nil},
		{"wrong_principal_csrf","POST","/user/keys","fixture-actions-alice",revoke(bobToken,f.ak.id),403,nil},
		{"other_members_key","POST","/user/keys","fixture-actions-alice",revoke(aliceToken,f.bk.id),403,nil},
	} {
		t.Run(tc.name,func(t *testing.T){
			code,_,_ := f.call(t,tc.method,tc.path,tc.user,tc.form,tc.tweak)
			if code != tc.want { t.Fatalf("status %d want %d",code,tc.want) }
		})
	}
	f.member(t,f.alice,80,2,true)
	f.key(t,f.ak.id,true)
	f.key(t,f.bk.id,true)
	f.audit(t,f.alice,"update",0)
	f.audit(t,f.alice,"revoke_key",0)
	f.audit(t,f.bob,"revoke_key",0)

	bulk := url.Values{"csrf":{aliceToken},"action":{"bulk_disable_keys"},"key_ids":{f.ak.id,f.bk.id,f.ak.id}}
	for i:=0;i<2;i++ {
		code,h,_ := f.call(t,"POST","/user/keys","fixture-actions-alice",bulk.Encode(),nil)
		if code != 303 || h.Get("Location") != "/admin?view=keys" { t.Fatalf("bulk disable: %d",code) }
	}
	f.key(t,f.ak.id,false)
	f.key(t,f.bk.id,true)
	f.audit(t,f.alice,"revoke_key",1)
	f.audit(t,f.bob,"revoke_key",0)
	bulk.Set("action","bulk_enable_keys")
	code,_,_ := f.call(t,"POST","/user/keys","fixture-actions-alice",bulk.Encode(),nil)
	if code != 303 { t.Fatalf("bulk enable: %d", code) }
	f.key(t,f.ak.id,true)
	f.key(t,f.bk.id,true)
	f.audit(t,f.alice,"enable_key",1)
	f.audit(t,f.bob,"enable_key",0)
}

func TestSyntheticPanelHTTPBudgetUnitBoundaries(t *testing.T) {
	for _, tc := range []struct{raw,unit string; want int64; invalid bool}{
		{"1000000000000","",1000000000000,false},{"1000000000001","",0,true},{"00001","",1,false},
		{".000001","M",1,false},{".001","K",1,false},{"0.000001","K",0,true},
		{"1000000","M",1000000000000,false},{"1000000.000001","M",0,true},
		{"1.0","",0,true},{"-1","M",0,true},{"1e2","K",0,true},{"1","k",0,true},
	}{
		got,err := panelActionBudget(tc.raw,tc.unit)
		if (err != nil) != tc.invalid || got != tc.want { t.Fatalf("budget (%q,%q)=%d error=%v",tc.raw,tc.unit,got,err) }
	}
}
