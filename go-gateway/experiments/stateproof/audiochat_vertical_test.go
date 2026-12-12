package stateproof

import (
    "context"
    "database/sql"
    "encoding/base64"
    "errors"
    "fmt"
    "io"
    "net/http"
    "net/http/httptest"
    "strings"
    "sync/atomic"
    "testing"
    "time"

    "github.com/Kiva007/KivaStep/go-gateway/audio/audiochat"
    "github.com/Kiva007/KivaStep/go-gateway/chat"
)

type audioChatSQLite struct {
    audioAdmission
    finishes atomic.Int64
    lost bool
}

func (a *audioChatSQLite) ReserveAudioChat(ctx context.Context,r chat.AdmissionRequest) (string,error) {
    if r.Model!=audiochat.Model||r.Hold<1||r.Hold>audiochat.MaxHold {return "",errInput}
    return a.reserve(ctx,r,nil)
}

func (a *audioChatSQLite) FinalizeAudioChat(ctx context.Context,id string,o audiochat.Outcome) error {
    a.finishes.Add(1)
    f:=final{status:o.Status,reason:&o.Reason,ttftMS:&o.LatencyMS,latencyMS:&o.LatencyMS}
    if o.UpstreamID!="" {f.upstreamID=&o.UpstreamID}
    if o.Status=="settled" {
        if o.Usage==nil||o.Credits==nil||*o.Credits<0 {return errInput}
        price:=float64(*o.Credits)
        f.consumed,f.credits=o.Credits,&price
        f.prompt,f.completion,f.cached=&o.Usage.Input,&o.Usage.Output,o.Usage.Cached
    } else if o.Usage!=nil||o.Credits!=nil {return errInput}
    ok,err:=a.state.finish(ctx,id,f)
    if err!=nil {return err}
    if !ok||a.lost {return errors.New("synthetic Audio Chat finalize acknowledgement unavailable")}
    return nil
}

type audioChatWriteWitness struct {
    http.ResponseWriter
    beforeSuccess func()
}

func (w audioChatWriteWitness) WriteHeader(code int) {
    if code==200 {w.beforeSuccess()}
    w.ResponseWriter.WriteHeader(code)
}

func TestSyntheticAudioChatSQLitePolicy(t *testing.T) {
    const complete="{\"id\":\"fixture-audio-answer\",\"model\":\"stepaudio-2.5-chat\",\"choices\":[{\"message\":{\"content\":\"fixture-public-output\"}}],\"usage\":{\"prompt_tokens\":143,\"completion_tokens\":7,\"total_tokens\":150,\"cached_tokens\":0}}"
    const unpriced="{\"model\":\"stepaudio-2.5-chat\",\"usage\":{\"prompt_tokens\":143,\"completion_tokens\":7,\"total_tokens\":150}}"
    f:=make([]byte,288)
    copy(f,[]byte{0xff,0xf3,0x88,0})
    raw:=fmt.Sprintf("{\"model\":\"stepaudio-2.5-chat\",\"max_completion_tokens\":32,\"messages\":[{\"role\":\"user\",\"content\":[{\"type\":\"input_audio\",\"input_audio\":{\"format\":\"mp3\",\"data\":\"%s\"}}]}]}",base64.StdEncoding.EncodeToString(f))
    plan,err:=audiochat.Prepare([]byte(raw))
    mustError(t,err,nil)
    for _,tc:=range []struct{
        name,returned,ledgerStatus,key string
        code,originStatus int
        disable,noMember,lost bool
        budget int64
    }{
        {"trusted",complete,"settled",audioFixtureKey,200,200,false,false,false,10000},
        {"lost_final_ACK",complete,"settled",audioFixtureKey,503,200,false,false,true,10000},
        {"unpriced",unpriced,"unknown",audioFixtureKey,200,200,false,false,false,10000},
        {"truncated","{\"usage\":","unknown",audioFixtureKey,502,200,false,false,false,10000},
        {"upstream_reject","fixture-upstream-secret-output","released",audioFixtureKey,429,429,false,false,false,10000},
        {"off","","",audioFixtureKey,404,200,true,false,false,10000},
        {"not_allowed","","",audioFixtureKey,403,200,false,true,false,10000},
        {"bad_key","","","ksm_invalid",401,200,false,false,false,10000},
        {"no_budget","","",audioFixtureKey,429,200,false,false,false,0},
    } {
        t.Run(tc.name,func(t *testing.T) {
            l,witness:=audioSeed(t,tc.budget)
            a:=&audioChatSQLite{audioAdmission:audioAdmission{state:l},lost:tc.lost}
            var posted atomic.Int64
            origin:=httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
                posted.Add(1)
                b,e:=io.ReadAll(r.Body)
                if e!=nil||r.Method!=http.MethodPost||r.URL.Path!=audiochat.StepPlanPath||
                    r.Header.Get("Authorization")!="Bearer "+audioUpstreamKey||
                    string(b)!=string(plan.Wire) {
                    t.Error("unexpected Audio Chat dispatch")
                }
                w.Header().Set("Content-Type","application/json")
                w.Header().Set("X-Request-Id","audio-probe-header-id")
                w.WriteHeader(tc.originStatus)
                _,_=io.WriteString(w,tc.returned)
            }))
            defer origin.Close()
            cfg:=origin.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
            cfg.InsecureSkipVerify=false
            transport,err:=chat.NewLocalTransport(chat.LocalTransportConfig{
                Authority:strings.TrimPrefix(origin.URL,"https://"),MockKey:audioUpstreamKey,
                TLS:cfg,FirstEvent:time.Second,Idle:time.Second,Connect:time.Second,
            })
            mustError(t,err,nil)
            roster:=map[string]struct{}{"member-a":{}}
            if tc.noMember {roster=nil}
            h:=&audiochat.Handler{Enabled:!tc.disable,Members:roster,Slots:&chat.Slots{},Ledger:a,Transport:transport}
            var witnessed atomic.Int64
            server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
                h.ServeHTTP(audioChatWriteWitness{ResponseWriter:w,beforeSuccess:func() {
                    actual,e:=readAudioStored(witness)
                    if e!=nil||actual.status!=tc.ledgerStatus {t.Error("downstream before durable finish")}
                    witnessed.Add(1)
                }},r)
            }))
            defer server.Close()
            code,body:=audioSQLitePOST(t,server.URL,audiochat.Route,tc.key,raw)
            if code!=tc.code {t.Fatalf("status=%d want=%d",code,tc.code)}
            if tc.code==200 {
                if body!=tc.returned||witnessed.Load()!=1 {t.Fatal("whole success not returned after commit")}
            } else if strings.Contains(body,"fixture-public-output")||strings.Contains(body,"fixture-upstream-secret-output") {
                t.Fatal("provider payload exposed on failure")
            }
            actual,e:=readAudioStored(witness)
            if tc.ledgerStatus=="" {
                if !errors.Is(e,sql.ErrNoRows)||posted.Load()!=0||a.finishes.Load()!=0 {t.Fatal("rejected before dispatch should not write or POST")}
                return
            }
            if e!=nil||actual.status!=tc.ledgerStatus||actual.reserved!=plan.Hold||posted.Load()!=1||a.finishes.Load()!=1 {
                t.Fatalf("bad durable outcome state=%s dispatch=%d finishes=%d err=%v",actual.status,posted.Load(),a.finishes.Load(),e)
            }
            if tc.ledgerStatus=="settled" {
                if !actual.consumed.Valid||actual.consumed.Int64!=2083||!actual.credits.Valid||actual.credits.Float64!=2083||
                    !actual.input.Valid||actual.input.Int64!=143||!actual.output.Valid||actual.output.Int64!=7||
                    actual.cacheRows!=1 {t.Fatal("incorrect exact usage settlement")}
                if _,err:=l.finish(context.Background(),audioRowID,final{status:"released"});err!=nil {t.Fatal(err)}
                reread,err:=readAudioStored(witness)
                if err!=nil||reread.status!="settled"||reread.consumed.Int64!=2083 {t.Fatal("duplicate finalization changed debit")}
            } else if actual.consumed.Valid||actual.credits.Valid {t.Fatal("untrusted or refused result moved budget")}
        })
    }
}
