package stateproof

import (
 "context"
 "encoding/json"
 "net/http"
 "net/url"
 "strings"
 "testing"
)

func TestSyntheticPanelHTTPKeyCopyLogout(t *testing.T){
 f:=newPanelActionTestFixture(t)
 alice:="fixture-actions-alice"
 ac,_:=f.csrf(t,alice);bc,_:=f.csrf(t,"fixture-actions-bob");ad,_:=f.csrf(t,"admin")
 copyForm:=func(cs,id string)string{return url.Values{"csrf":{cs},"key_id":{id}}.Encode()}
 for _,tc:=range []struct{user,path,csrf,id,want string}{
 {alice,"/user/key",ac,f.ak.id,f.ak.token},{"admin","/admin/key",ad,f.bk.id,f.bk.token},
 }{
 req,_:=http.NewRequest("POST",f.server.URL+tc.path,strings.NewReader(copyForm(tc.csrf,tc.id)))
 pass:=panelMemberTestPassword;if tc.user=="admin"{pass=panelAdminTestPassword}
 req.SetBasicAuth(tc.user,pass);req.Header.Set("Content-Type","application/x-www-form-urlencoded");req.Header.Set("Origin",f.server.URL)
 resp,err:=f.server.Client().Do(req);if err!=nil{t.Fatal("private request failed")}
 var out map[string]string;e:=json.NewDecoder(resp.Body).Decode(&out);resp.Body.Close()
 if resp.StatusCode!=200||resp.Header.Get("Cache-Control")!="no-store"||e!=nil||len(out)!=1||out["key"]!=tc.want{t.Fatalf("authorized copy failed: %d",resp.StatusCode)}
 }
 var n int
 if err:=f.db.db.QueryRowContext(context.Background(),"SELECT count(*) FROM member_keys WHERE key_plain IS NOT NULL").Scan(&n);err!=nil||n!=0{t.Fatal("unexpected stored plaintext")}
 for _,tc:=range []struct{name,user,path,form string;status int;tweak func(*http.Request)}{
 {"foreign",alice,"/user/key",copyForm(ac,f.bk.id),404,nil},{"absent",alice,"/user/key",copyForm(ac,"000000000000ffff"),404,nil},
 {"wrong role",alice,"/admin/key",copyForm(ac,f.ak.id),401,nil},{"no basic","","/user/key",copyForm(ac,f.ak.id),401,nil},
 {"foreign csrf",alice,"/user/key",copyForm(bc,f.ak.id),403,nil},{"wrong origin",alice,"/user/key",copyForm(ac,f.ak.id),403,func(r *http.Request){r.Header.Set("Origin","https://example.invalid")}},
 {"missing origin",alice,"/user/key",copyForm(ac,f.ak.id),403,func(r *http.Request){r.Header.Del("Origin")}},
 {"duplicate",alice,"/user/key",copyForm(ac,f.ak.id)+"&csrf=x",400,nil},
 }{t.Run(tc.name,func(t *testing.T){c,h,b:=f.call(t,"POST",tc.path,tc.user,tc.form,tc.tweak);if c!=tc.status||h.Get("Cache-Control")!="no-store"{t.Fatalf("code %d",c)};if c==404&&!strings.Contains(b,"key_unavailable"){t.Fatal("existence oracle")}})}
 tx,e:=f.db.db.BeginTx(context.Background(),nil);if e!=nil{t.Fatal(e)}
 _,e=tx.ExecContext(context.Background(),"UPDATE member_keys SET key_cipher=NULL WHERE id=?",f.ak.id);if e!=nil{tx.Rollback();t.Fatal(e)};if e=tx.Commit();e!=nil{t.Fatal(e)}
 c,_,b:=f.call(t,"POST","/user/key",alice,copyForm(ac,f.ak.id),nil);if c!=404||!strings.Contains(b,"key_unavailable"){t.Fatal("no cipher must be unavailable")}
 for _,path:=range []string{"/logout","/admin/logout"}{
 c,h,b:=f.call(t,"GET",path,"","",nil);if c!=401||!strings.Contains(h.Get("WWW-Authenticate"),"KivaStep prod panel")||!strings.Contains(b,"已退出登录"){t.Fatal("missing Basic challenge")}
 for _,u:=range []string{alice,"admin"}{c,h,_=f.call(t,"GET",path,u,"",nil);if c!=303||h.Get("Location")!="/admin"{t.Fatal("valid Basic redirect")}}
 }
 for _,path:=range []string{"/admin?view=keys","/admin?view=logs","/admin","/user/key","/admin/key"}{_,_,_=f.call(t,"GET",path,alice,"",nil)}
}
