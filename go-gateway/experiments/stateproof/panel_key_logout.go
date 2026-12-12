package stateproof

import (
 "crypto/hmac"
 "encoding/json"
 "errors"
 "io"
 "mime"
 "net/http"
 "strings"
)

// HTTP Basic has no revocable session. This is a challenge/redirect, not a
// claim that responding 401 clears a browser's password store.
func (h *syntheticPanelActions) serveKeyLogout(w http.ResponseWriter,r *http.Request) bool {
 path:=r.URL.EscapedPath()
 switch path {case "/logout","/admin/logout","/admin/key","/user/key":default:return false}
 panelReadHeaders(w)
 if !panelFixtureHost.MatchString(r.Host)||r.URL.IsAbs()||len(r.Header.Values("X-Forwarded-Host"))!=0 {panelReadError(w,403,"local_host_required");return true}
 if path=="/logout"||path=="/admin/logout" {
  if r.Method!="GET"{panelReadError(w,404,"not_found");return true}
  u,_,_:=r.BasicAuth()
  if _,_,err:=h.authenticate(r,u=="admin");err!=nil {
    var rej rejection
    if !errors.As(err,&rej)||rej.HTTP!=401 {panelActionError(w,err);return true}
    w.Header().Set("WWW-Authenticate",`Basic realm="KivaStep prod panel", charset="UTF-8"`)
    w.Header().Set("Content-Type","text/html; charset=utf-8"); w.WriteHeader(401)
    _,_=io.WriteString(w,`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>已退出登录 · KivaStep</title><h1>已退出登录</h1><a href="/admin">重新登录</a></html>`);return true
  }
  w.Header().Set("Location","/admin");w.WriteHeader(303);return true
 }
 if r.Method!="POST"{panelReadError(w,404,"not_found");return true}
 p,who,err:=h.authenticate(r,path=="/admin/key")
 if err!=nil{panelActionError(w,err);return true}
 ct:=r.Header.Values("Content-Type")
 var typ string
 if len(ct)==1{typ,_,_=mime.ParseMediaType(ct[0])}
 if typ!="application/x-www-form-urlencoded"{panelReadError(w,415,"expected_form");return true}
 scheme:="http"; if r.TLS!=nil{scheme="https"}
 origin:=r.Header.Values("Origin")
 if len(origin)!=1||origin[0]!=scheme+"://"+r.Host{panelReadError(w,403,"invalid_origin");return true}
 form,err:=panelActionForm(r);if err!=nil{panelActionError(w,err);return true}
 if len(form)>16{panelReadError(w,400,"invalid_form");return true}
 for _,v:=range form{if len(v)!=1{panelReadError(w,400,"repeated_form_value");return true}}
 if !hmac.Equal([]byte(form.Get("csrf")),[]byte(h.token(who))){panelReadError(w,403,"invalid_csrf");return true}
 id:=form.Get("key_id");if !panelActionKeyID.MatchString(id){panelReadError(w,400,"invalid_key_id");return true}
 key,err:=h.admin.keyCopy(r.Context(),p,id)
 if errors.Is(err,keyNotOwned)||errors.Is(err,keyNotFound)||errors.Is(err,keyUnavailable){panelReadError(w,404,"key_unavailable");return true}
 if err!=nil||strings.TrimSpace(key)==""{panelReadError(w,500,"panel_storage_unavailable");return true}
 w.Header().Set("Content-Type","application/json")
 _=json.NewEncoder(w).Encode(struct{Key string `json:"key"`}{key})
 return true
}
