//go:build linux

package stateproof

import (
	"context"
	"errors"
	"io"
	"time"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const releaseOperatorDir = "/run/kivastep-release/operator"
const legacyFenceFile = "legacy-writer-sealed"
const legacyFenceContents = "KivaStep legacy writer seal verified v1\n"

var errReleaseLegacyFence = errors.New("production activation requires separate root-attested legacy writer closure")
var errReleasePending = errors.New("release requires drained ledger with no unresolved dispatch")

func runReleaseGateway(ctx context.Context, cfg DeploymentConfig, ready func(net.Addr) error) error {
	if ready == nil { return errReleaseAuthority }
	return withReleaseInputs(ctx,cfg,func(l *ledger, creds *releaseCredentials) error {
		return serveReleaseLocked(ctx,cfg,l,creds,ready)
	})
}

// Caller owns both stable writer locks throughout startup, private operations,
// public serving, terminal accounting, and drain. Never recover legacy rows
// speculatively: if clean cutover cannot be established, leave the ledger alone.
func serveReleaseLocked(ctx context.Context, cfg DeploymentConfig, l *ledger, creds *releaseCredentials, ready func(net.Addr)error) error {
	identity, err := newReleaseIdentityPolicies(l,releaseIdentityConfig{PublicHost:cfg.Release.PublicHost, AdminPassword:creds.adminPassword, AEAD:creds.aead[:]})
	if err != nil { return err }
	roster := make(map[string]struct{},len(cfg.Release.AudioMembers))
	for _,id := range cfg.Release.AudioMembers { roster[id]=struct{}{} }
	slots := &chat.Slots{}
	build := func(secret string)(http.Handler,error) {
		clients,err := newFixedProviderClients(secret)
		if err != nil { return nil, err }
		admission := &probeRouteAdmission{state:l,client:clients.probe,mockKey:secret,durableDispatch:true}
		audio := audioAdmission{state:l}
		deps := gatewayRuntimeDependencies{
			mode:"prod-real", transport:clients.chat,textAdmission:admission,
			asrClient:clients.asr,asrAdmission:audio,ttsClient:clients.tts,ttsAdmission:audio,
			loadTTSKey:func(context.Context)string{return secret},slots:slots,
			panel:identity.panel,memberInfo:identity.memberInfo,
			hostPolicy:func(h http.Handler)http.Handler{return h},memberPolicy:identity.memberPolicy,
		}
		if len(roster)!=0 {
			deps.audioChatAdmission=fixtureAudioChatAdmission{admission}
			deps.audioChatMembers=roster
		}
		// Realtime is open to authenticated members in pinned Python;
		// only Audio Chat uses the explicit cohort.
		deps.realtime=func(slots *chat.Slots)(http.Handler,error){
			route:=newGatewayRealtimeRoute(l,slots,clients.realtime,secret,
				func(r *http.Request)bool{return r.Host==releasePolicyHost&&localProxyPeer(r.RemoteAddr)},
				func(token string)bool{return strings.HasPrefix(token,"ksm_")},nil)
			route.allowedMember=func(string)bool{return true}
			return route,nil
		}
		return assembleGatewayRuntime(deps)
	}
	secret,err:=creds.loadProvider(ctx)
	if err!=nil{return err}
	first,err:=build(secret)
	if err!=nil{return err}
	router:=identity.hostPolicy(&releaseRotationRouter{key:secret,current:first,load:creds.loadProvider,build:build})
	if err:=requireReleaseDrain(ctx,l);err!=nil{return err}
	var manual,scheduled *privateDispositionService
	defer func(){
		if scheduled!=nil{scheduled.Close()}
		if manual!=nil{manual.Close()}
	}()
	return serveGatewayListener(ctx,cfg.Listen,router,func()error{
		dir,info,err:=releaseOpenDir(releaseOperatorDir)
		if err!=nil{return err}
		dir.Close()
		if !releaseOwner(info,uint32(os.Geteuid()),false){return errPrivateDisposition}
		for _,name := range []string{privateDispositionBasename,"scheduler.sock"} {
			if _,err:=os.Lstat(filepath.Join(releaseOperatorDir,name));!os.IsNotExist(err){return errPrivateDisposition}
		}
		if err:=l.activateDispatchSchema(ctx);err!=nil{return err}
		if err:=l.activateScheduledJobs(ctx);err!=nil{return err}
		operator:=privateDispositionConfig{directory:releaseOperatorDir,operatorUID:cfg.Release.OperatorUID,groupGID:cfg.Release.OperatorGID}
		manual,err=startPrivateDisposition(ctx,l,operator)
		if err!=nil{return err}
		scheduled,err=startScheduledDisposition(ctx,l,operator,true)
		return err
	},ready)
}

func requireReleaseDrain(ctx context.Context,l *ledger) error {
	db,err:=l.db.connect(ctx)
	if err!=nil{return err}
	defer db.close()
	var inflight,dispatch bool
	if err:=db.sqlQuery(ctx,`SELECT EXISTS(SELECT 1 FROM main.requests WHERE status='inflight'),
		EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='go_dispatch' COLLATE NOCASE)`).Scan(&inflight,&dispatch);err!=nil||inflight{return errReleasePending}
	if dispatch{
		var blocked bool
		if err:=db.sqlQuery(ctx,`SELECT EXISTS(SELECT 1 FROM main.go_dispatch WHERE phase!='finalized')`).Scan(&blocked);err!=nil||blocked{return errReleasePending}
	}
	return nil
}

// One validated credential per public inference request, including its pre-
// and post-probe. A rotation never swaps clients mid-request or resets slots.
// Failed credential reads never use the previous provider key for inference.
type releaseRotationRouter struct {
	mu sync.Mutex
	key string
	current http.Handler
	load func(context.Context)(string,error)
	build func(string)(http.Handler,error)
}
func (a *releaseRotationRouter) ServeHTTP(w http.ResponseWriter,r *http.Request){
	var next http.Handler
	if err:=func() error{
		a.mu.Lock()
		defer a.mu.Unlock()
		switch r.URL.EscapedPath(){
		case "/v1/chat/completions","/step_plan/v1/chat/completions","/v1/messages","/step_plan/v1/messages",
			"/v1/audio/asr/sse","/step_plan/v1/audio/asr/sse","/v1/audio/speech","/step_plan/v1/audio/speech",
			"/v1/realtime","/step_plan/v1/realtime":
			key,err:=a.load(r.Context())
			if err!=nil{return err}
			if key!=a.key{
				h,err:=a.build(key)
				if err!=nil{return err}
				a.current,a.key=h,key
			}
		}
		next=a.current
		return nil
	}();err!=nil{
		w.Header().Set("Connection","close")
		panelReadError(w,503,"upstream_credential_unavailable")
		return
	}
	if r.Method == http.MethodPost && (r.URL.EscapedPath()=="/step_plan/v1/audio/asr/sse" || r.URL.EscapedPath()=="/v1/audio/asr/sse") {
		next.ServeHTTP(&releaseASRResponse{ResponseWriter:w,req:r},r)
		return
	}
	next.ServeHTTP(w,r)
}

// Nginx buffers ASR and writes it to this loopback server. For a rejected
// Content-Length above Go's 256 KiB automatic discard, abandoning unread
// bytes may reset TCP before Nginx relays the already decided 401.
// Discard only after rejection, with a finite byte/time limit, no upload
// parsing, no origin or ledger, and no rejected 100-continue.
type releaseASRResponse struct {
	http.ResponseWriter
	req *http.Request
}

func (w *releaseASRResponse) Unwrap() http.ResponseWriter {return w.ResponseWriter}
func (w *releaseASRResponse) WriteHeader(status int) {
	const maxBuffered = 10<<20 // deployed Nginx ASR location
	r:=w.req
	if status==http.StatusUnauthorized && r.Body!=nil && r.ContentLength>256<<10 &&
		r.ContentLength<=maxBuffered && len(r.TransferEncoding)==0 && r.Header.Get("Expect")==""{
		c:=http.NewResponseController(w.ResponseWriter)
		if c.SetReadDeadline(time.Now().Add(2*time.Second))==nil {
			_,_=io.CopyN(io.Discard,r.Body,r.ContentLength)
			w.Header().Set("Connection","close")
		}
	}
	w.ResponseWriter.WriteHeader(status)
}
