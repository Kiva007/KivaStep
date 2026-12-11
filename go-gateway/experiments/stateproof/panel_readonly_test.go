package stateproof

import (
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const (
	panelAdminTestPassword = "synthetic-only-panel-admin"
	panelMemberTestPassword = "fixture:密码only"
	panelOldTestKey = "fixture-legacy-plain-never-render"
	panelCipherTestKey = "fixture-cipher-never-render"
)

func syntheticPanelFixture(t *testing.T) (*ledger, *httptest.Server) {
	t.Helper()
	l,_ := fixture(t)
	ctx := context.Background()
	digest,err := writePassword(panelMemberTestPassword)
	if err != nil {
		t.Fatal(err)
	}
	tx,err := l.db.BeginTx(ctx,nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(q string,args ...any) {
		t.Helper()
		if _,err := tx.ExecContext(ctx,q,args...); err != nil {
			t.Fatal(err)
		}
	}
	for _,m := range []string{"member-a","member-x","member-d","member-deleted"} {
		exec("UPDATE members SET login=?,password_hash=? WHERE id=?","login-"+m,digest,m)
	}
	exec("UPDATE members SET name=?,concurrency_limit=3 WHERE id='member-a'","甲方 <script>")
	exec(`UPDATE member_keys SET label=?, key_plain=?,key_cipher=?, key_used_carry=11,key_used_carry_period='2027-01' WHERE id='key-a'`,
		"甲 Key <script>",panelOldTestKey,panelCipherTestKey)
	exec(`UPDATE member_keys SET label='乙独有 Key',key_used_carry=13,key_used_carry_period='2026-12' WHERE id='key-x'`)
	exec(`UPDATE member_keys SET label='零预算 Key' WHERE id='key-zero'`)
	for _,v := range []struct {
		id,member,key,period,status string
		reserved int64
		consumed any
	}{
		{"panel-1","member-a","key-a","2027-01","settled",12,7},
		{"panel-2","member-a","key-a","2027-01","unknown",23,nil},
		{"panel-3","member-a","key-a","2027-01","inflight",19,nil},
		{"panel-4","member-a","key-a","2027-01","released",31,nil},
		{"panel-5","member-a","key-a","2026-12","settled",51,51},
		{"panel-6","member-x","key-x","2027-01","settled",41,41},
	} {
		exec(`INSERT INTO requests (id,member_id,key_id,period,model,reserved,consumed,status,at)
VALUES (?,?,?,?,'step-5',?,?,?,?)`,v.id,v.member,v.key,v.period,v.reserved,v.consumed,v.status,firstMonth)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	p,err := newSyntheticPanel(l,sha256.Sum256([]byte("admin:"+panelAdminTestPassword)))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(p)
	t.Cleanup(server.Close)
	return l,server
}

func panelReadTestHTTP(t *testing.T, srv *httptest.Server, method,path,user,password string, alter func(*http.Request)) (int,http.Header,string) {
	t.Helper()
	client := srv.Client()
	client.Timeout = 8*time.Second
	client.CheckRedirect = func(*http.Request,[]*http.Request) error { return http.ErrUseLastResponse }
	request,err := http.NewRequest(method,srv.URL+path,nil)
	if err != nil {
		t.Fatal(err)
	}
	if user != "" {
		request.SetBasicAuth(user,password)
	}
	if alter != nil {
		alter(request)
	}
	response,err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	b,err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	body := string(b)
	for _,secret := range []string{panelAdminTestPassword,panelMemberTestPassword,panelOldTestKey,panelCipherTestKey,
		"ksm_fixture_a","ksm_fixture_x",hash("ksm_fixture_a"),hash("ksm_fixture_x"),"pbkdf2_sha256","<script>"} {
		if strings.Contains(body,secret) {
			t.Fatal("panel exposes credential material or unescaped markup")
		}
	}
	return response.StatusCode,response.Header,body
}

func TestSyntheticPanelHTTPOverviewScoping(t *testing.T) {
	_,srv := syntheticPanelFixture(t)
	code,header,body := panelReadTestHTTP(t,srv,"GET","/admin?view=overview&member=member-x&role=admin",
		"login-member-a",panelMemberTestPassword,nil)
	if code != 200 || header.Get("Cache-Control") != "no-store" || header.Get("Set-Cookie") != "" ||
		header.Get("X-Frame-Options") != "DENY" || !strings.Contains(header.Get("Content-Security-Policy"),"default-src 'none'") ||
		header.Get("Content-Type") != "text/html; charset=utf-8" || !strings.Contains(body,"成员面板") ||
		!strings.Contains(body,"甲方 &lt;script&gt;") || !strings.Contains(body,"2027-01") ||
		!strings.Contains(body,"<td>200</td><td>3</td><td>17</td><td>23</td><td>19</td>") ||
		strings.Contains(body,"member-x") || strings.Contains(body,"管理台") {
		t.Fatalf("member panel failed scope/usage/privacy checks (status %d)",code)
	}
	code,_,body = panelReadTestHTTP(t,srv,"GET","/admin/","admin",panelAdminTestPassword,nil)
	if code != 200 || !strings.Contains(body,"管理台") || !strings.Contains(body,"member-x") || strings.Contains(body,"member-deleted") {
		t.Fatalf("admin overview scope incorrect (status %d)",code)
	}
}

func TestSyntheticPanelHTTPKeyListPrivacyAndCarry(t *testing.T) {
	_,srv := syntheticPanelFixture(t)
	code,_,body := panelReadTestHTTP(t,srv,"GET","/admin?view=keys&member=member-x&key=key-x&ksort=status&kdir=desc",
		"login-member-a",panelMemberTestPassword,nil)
	if code != 200 || !strings.Contains(body,"甲 Key &lt;script&gt;") || !strings.Contains(body,hash("ksm_fixture_a")[:8]) ||
		!strings.Contains(body,"<td>150</td><td>60</td>") || !strings.Contains(body,"<td>不限</td>") ||
		!strings.Contains(body,"<td>0</td><td>0</td>") || strings.Contains(body,"乙独有 Key") {
		t.Fatalf("member key scope, cap or carry incorrect (status %d)",code)
	}
	code,_,body = panelReadTestHTTP(t,srv,"GET","/admin?view=keys&ksort=member&kdir=desc","admin",panelAdminTestPassword,nil)
	if code != 200 || !strings.Contains(body,"乙独有 Key") || !strings.Contains(body,"<td>member-x</td>") ||
		!strings.Contains(body,"<td>不限</td><td>41</td>") || !strings.Contains(body,"甲 Key &lt;script&gt;") {
		t.Fatalf("admin key scope or stale-period carry incorrect (status %d)",code)
	}
}

func TestSyntheticPanelHTTPGuardsAndNoMutation(t *testing.T) {
	l,srv := syntheticPanelFixture(t)
	for _,tc := range []struct {
		name,method,path,user,password string
		alter func(*http.Request)
		want int
	}{
		{"anonymous","GET","/admin","","",nil,401},
		{"bearer","GET","/admin","","",func(r *http.Request){r.Header.Set("Authorization","Bearer ksm_fixture_a")},401},
		{"cookie","GET","/admin","","",func(r *http.Request){r.Header.Set("Cookie","role=admin")},401},
		{"api_key_as_password","GET","/admin","login-member-a","ksm_fixture_a",nil,401},
		{"duplicate_credentials","GET","/admin","login-member-a",panelMemberTestPassword,func(r *http.Request){r.Header.Add("Authorization","Basic Zm9vOmJhcg==")},401},
		{"disabled","GET","/admin","login-member-d",panelMemberTestPassword,nil,401},
		{"deleted","GET","/admin","login-member-deleted",panelMemberTestPassword,nil,401},
		{"bad_host","GET","/admin","admin",panelAdminTestPassword,func(r *http.Request){r.Host="external.invalid";r.Header.Set("X-Forwarded-Host","127.0.0.1")},403},
		{"post_overview","POST","/admin?view=keys&action=rotate","admin",panelAdminTestPassword,nil,405},
		{"copy_not_in_slice","POST","/admin/key","admin",panelAdminTestPassword,nil,404},
		{"legacy_alias","GET","/user/?redirect=https://external.invalid","","",nil,302},
		{"query_limit","GET","/admin?"+strings.Repeat("unused=1&",17),"admin",panelAdminTestPassword,nil,400},
	} {
		t.Run(tc.name,func(t *testing.T){
			code,h,_ := panelReadTestHTTP(t,srv,tc.method,tc.path,tc.user,tc.password,tc.alter)
			if code != tc.want || h.Get("Cache-Control") != "no-store" {
				t.Fatalf("status=%d, want=%d",code,tc.want)
			}
			if code == 401 && !strings.HasPrefix(h.Get("WWW-Authenticate"),"Basic ") ||
				code == 405 && h.Get("Allow") != "GET" || code == 302 && h.Get("Location") != "/admin" {
				t.Fatal("wrong auth challenge, method or legacy redirect metadata")
			}
		})
	}
	var audit int
	err := l.db.QueryRowContext(context.Background(),"SELECT count(*) FROM audit").Scan(&audit)
	if err != nil || audit != 0 {
		t.Fatalf("expected no panel audit writes: %d, %v",audit,err)
	}
}
