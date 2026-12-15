//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

func TestReleaseIdentityPolicies(t *testing.T) {
	const (
		proxyPassword = "sample-release-admin-password"
		memberPassword = "sample-release-member-password"
		aliceLogin = "release-alice"
		bobLogin = "release-bob"
	)
	ctx := context.Background()
	l, _ := fixture(t)
	key := bytes.Repeat([]byte{1}, 32)
	proof, err := newAdminProof(l, key)
	if err != nil {
		t.Fatal(err)
	}
	add := func(login, name string) (string, issuedKey) {
		t.Helper()
		id, k, err := proof.memberCreate(ctx, principal{isAdmin:true}, newMember{
			name:name, login:login, password:memberPassword, budget:100, concurrency:2,
		})
		if err != nil || allowedFixtureKey(k.token) {
			t.Fatalf("unable to issue independent rehearsal member: %v", err)
		}
		return id, k
	}
	alice, aliceKey := add(aliceLogin, "Alice isolated ledger")
	bob, bobKey := add(bobLogin, "Bob isolated ledger")
	operator := releaseIdentityConfig{PublicHost:releasePolicyHost, AdminPassword:proxyPassword, AEAD:key}
	bad := operator
	bad.PublicHost += ".invalid"
	if _, err := newReleaseIdentityPolicies(l, bad); err == nil {
		t.Fatal("policy accepted unpinned public host")
	}
	bad = operator
	bad.AdminPassword = "too-short"
	if _, err := newReleaseIdentityPolicies(l, bad); err == nil {
		t.Fatal("policy accepted invalid operator password")
	}
	policies, err := newReleaseIdentityPolicies(l, operator)
	if err != nil {
		t.Fatal(err)
	}
	audio := audioAdmission{state:l}
	h, err := assembleGatewayRuntime(gatewayRuntimeDependencies{
		mode:"rehearsal-release-identity",
		transport:&chat.LocalTransport{}, textAdmission:&probeRouteAdmission{state:l},
		asrClient:&asr.Client{}, asrAdmission:audio,
		ttsClient:&tts.LocalClient{}, ttsAdmission:audio,
		loadTTSKey:func(context.Context)string{return "unused-local-test"},
		panel:policies.panel, memberInfo:policies.memberInfo,
		hostPolicy:policies.hostPolicy, memberPolicy:policies.memberPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	type adjust func(*http.Request)
	call := func(method, path string, body url.Values, want int, adjusters ...adjust) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body.Encode()))
		req.Host, req.RemoteAddr = releasePolicyHost, "127.0.0.1:31900"
		if body != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		for _, change := range adjusters {
			change(req)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s status=%d want=%d", method, path, w.Code, want)
		}
		return w
	}
	bearer := func(token string) adjust { return func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) } }
	basic := func(login, pw string) adjust { return func(r *http.Request) { r.SetBasicAuth(login,pw) } }
	header := func(k,v string) adjust { return func(r *http.Request) { r.Header.Set(k,v) } }
	host := func(v string) adjust { return func(r *http.Request) { r.Host=v } }
	canonicalOrigin := header("Origin", "https://"+releasePolicyHost)
	const model="/step_plan/v1/models"
	const usage="/step_plan/v1/usage"
	call("GET",model,nil,401)
	call("GET",model,nil,401,bearer("ksm_fabricated-random-token"))
	call("GET",model,nil,401,header("X-Api-Key",aliceKey.token))
	call("GET",model,nil,401,bearer(aliceKey.token),func(r *http.Request){r.Header.Add("Authorization", "Bearer "+bobKey.token)})
	call("GET",model,nil,403,host("127.0.0.1:8775"),bearer(aliceKey.token))
	call("GET",model,nil,403,host(releasePolicyHost+".invalid"),bearer(aliceKey.token))
	call("GET",model,nil,403,header("X-Forwarded-Host",releasePolicyHost),bearer(aliceKey.token))
	call("GET",model,nil,403,bearer(aliceKey.token),func(r *http.Request){r.RemoteAddr="192.0.2.1:33123"})
	if content := call("GET",model,nil,200,bearer(aliceKey.token)).Body.String(); !strings.Contains(content,"step-5") {
		t.Fatal("valid new ledger token did not receive the model list")
	}
	for _, values := range [][3]string{{aliceKey.token,alice,bob},{bobKey.token,bob,alice}} {
		payload := call("GET",usage,nil,200,bearer(values[0])).Body.String()
		if !strings.Contains(payload,values[1]) || strings.Contains(payload,values[2]) ||
			strings.Contains(payload,values[0]) || strings.Contains(payload,hash(values[0])) {
			t.Fatal("usage violated identity scope")
		}
	}
	call("GET","/admin",nil,401,basic(aliceLogin,aliceKey.token))
	call("GET","/admin?view=members",nil,401,basic(aliceLogin,memberPassword))
	call("GET","/admin?view=members",nil,200,basic("admin",proxyPassword))
	manage := call("GET","/admin?view=keys&manage=1",nil,200,basic(aliceLogin,memberPassword)).Body.String()
	csrf := panelActionTestToken.FindStringSubmatch(manage)
	if len(csrf)!=2 || strings.Contains(manage,bobKey.id) || strings.Contains(manage,aliceKey.token) {
		t.Fatal("member panel did not scope form to the member")
	}
	copyForm := func(id string) url.Values { return url.Values{"csrf":{csrf[1]},"key_id":{id}} }
	call("POST","/user/key",copyForm(bobKey.id),404,basic(aliceLogin,memberPassword),canonicalOrigin)
	call("POST","/user/key",copyForm(aliceKey.id),403,basic(aliceLogin,memberPassword),header("Origin","http://"+releasePolicyHost),header("X-Forwarded-Proto","https"))
	call("POST","/user/key",copyForm(aliceKey.id),403,basic(aliceLogin,memberPassword),header("Origin","https://foreign.invalid"))
	call("POST","/user/key",copyForm(aliceKey.id),403,basic(aliceLogin,memberPassword),canonicalOrigin,func(r *http.Request){r.Header.Add("Origin","https://foreign.invalid")})
	call("POST","/user/key",copyForm(aliceKey.id),403,basic(aliceLogin,memberPassword),canonicalOrigin,header("Forwarded","host="+releasePolicyHost))
	if reply:=call("POST","/user/key",copyForm(aliceKey.id),200,basic(aliceLogin,memberPassword),canonicalOrigin); !strings.Contains(reply.Body.String(),aliceKey.token) || reply.Header().Get("Cache-Control")!="no-store" {
		t.Fatal("scoped encrypted key copy did not use the authorized member")
	}
	revoke := copyForm(aliceKey.id)
	revoke.Set("action","revoke_key")
	call("POST","/user/keys",revoke,403,basic(aliceLogin,memberPassword),header("Origin","http://"+releasePolicyHost))
	call("GET",usage,nil,200,bearer(aliceKey.token))
	call("POST","/user/keys",revoke,303,basic(aliceLogin,memberPassword),canonicalOrigin)
	call("GET",model,nil,401,bearer(aliceKey.token))
	call("GET",usage,nil,200,bearer(bobKey.token))
	call("GET",manualDisposalPath,nil,404,basic("admin",proxyPassword))
	call("GET",manualDisposalPath,nil,404,host("127.0.0.1:8775"),basic("admin",proxyPassword))
	call("GET",manualDisposalPath,nil,404,host("127.0.0.1:8775"),basic("admin",proxyPassword),header("X-Forwarded-Proto","https"))
	call("GET","/healthz",nil,200,host("127.0.0.1:8775"))
}
