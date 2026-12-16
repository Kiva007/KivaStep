//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestScheduledRuntime(t *testing.T){
	if os.Geteuid()==0{t.Skip("non-root scheduler")}
	ctx:=context.Background()
	legacy,state:=fixture(t)
	must:=func(err error){t.Helper();if err!=nil{t.Fatal(err)}}
	must(os.Chmod(state,0o700))
	must(os.Chmod(filepath.Join(state,"state.sqlite"),0o600))
	for _,lock:=range []string{legacyGatewayLock,syntheticWriterLock}{must(os.WriteFile(filepath.Join(state,lock),nil,0o600))}
	one:=int64(1000)
	seedDisposalTimeout(t,legacy,true,&one,nil,validDisposalProbe())
	secrets:=t.TempDir()
	must(os.Chmod(secrets,0o700))
	for file,data:=range map[string][]byte{"stepfun.key":[]byte("unit-scheduler-provider-not-live"),
		"admin.password":[]byte("unit-scheduler-admin-not-live"),"key-encryption.key":bytes.Repeat([]byte{7},32)}{
		must(os.WriteFile(filepath.Join(secrets,file),data,0o600))
	}
	dir,err:=os.MkdirTemp("/tmp","kivastep-scheduler-")
	must(err)
	defer os.RemoveAll(dir)
	sock:=filepath.Join(dir,schedulerSocketName)
 	call:=func(body string)scheduledResult{
		t.Helper()
		conn,err:=net.DialTimeout("unix",sock,time.Second);must(err)
		defer conn.Close()
		must(conn.SetDeadline(time.Now().Add(5*time.Second)))
		if body!=""{_,err=io.WriteString(conn,body+"\n");must(err)}
		var reply scheduledResult
		must(json.NewDecoder(conn).Decode(&reply))
		return reply
	}
	submit:=func(id string)string{return `{"op":"submit","job_id":"`+id+`","after_row_id":0,"limit":5}`}
	query:=func(id string)string{return `{"op":"query","job_id":"`+id+`"}`}
	must(withReleaseResources(ctx,state,secrets,"admin.password",func(l *ledger,_ *releaseCredentials)error{
		must(l.activateScheduledJobs(ctx))
		handler:=http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
			if r.URL.Path!="/healthz"{http.NotFound(w,r);return}
			w.WriteHeader(http.StatusOK)
		})
		run,cancel:=context.WithCancel(ctx);defer cancel()
		ready:=make(chan string,1)
		done:=make(chan error,1)
		go func(){
			done<-serveGatewayListener(run,"127.0.0.1:0",handler,nil,func(addr net.Addr)error{ready<-addr.String();return nil})
		}()
		var addr string
		select{case addr=<-ready:case err:=<-done:t.Fatalf("gateway stopped before scheduler: %v",err);case <-time.After(3*time.Second):t.Fatal("gateway not ready")}
		defer func(){cancel();select{case err:=<-done:must(err);case <-time.After(5*time.Second):t.Error("gateway did not drain")}}()
		s,err:=startScheduledDisposition(run,l,privateDispositionConfig{directory:dir,operatorUID:uint32(os.Geteuid())},true)
		must(err);defer s.Close()
		httpClient:=&http.Client{Timeout:time.Second,Transport:&http.Transport{Proxy:nil}}
		for path,want:=range map[string]int{"/healthz":200,"/admin/disposition":404,"/scheduler":404}{
			res,err:=httpClient.Get("http://"+addr+path);must(err);res.Body.Close()
			if res.StatusCode!=want{t.Fatalf("HTTP scheduler exposure: %s %d",path,res.StatusCode)}
		}
		for _,invalid:=range []string{`{"op":"manual","request_id":"row"}`,`{"op":"submit","job_id":"x","after_row_id":0,"limit":33}`,
		  `{"op":"query","job_id":"x","job_id":"y"}`}{
			if reply:=call(invalid);reply.State!="invalid"{t.Fatalf("invalid scheduled command accepted: %v",reply)}
		}
		if old:=call(query("failed"));old.State!="not_found"{t.Fatalf("unexpected receipt: %v",old)}
		txn,err:=l.db.BeginTx(ctx,nil);must(err);defer txn.Rollback()
		_,err=txn.ExecContext(ctx,`CREATE TRIGGER stop_scheduled_receipt BEFORE INSERT ON go_disposition_jobs WHEN NEW.job_id='failed' BEGIN SELECT RAISE(ABORT,'fixture'); END`)
		must(err);must(txn.Commit())
		if bad:=call(submit("failed"));bad.State!="unavailable"{t.Fatalf("expected failed job: %v",bad)}
		if failed:=call(query("failed"));failed.State!="not_found"{t.Fatalf("failed receipt persisted: %v",failed)}
		assertDisposalDB(t,l,"unknown",0,"auto_settle",0)
		first:=call(submit("stable-one"))
		if first.State!="completed"||first.Settled!=1||first.Scanned!=1{t.Fatalf("scheduled result: %v",first)}
		if query:=call(query("stable-one"));query!=first{t.Fatalf("scheduled query receipt differs: %v",query)}
		if retry:=call(submit("stable-one"));retry!=first{t.Fatalf("scheduled retry receipt differs: %v",retry)}
		if different:=call(`{"op":"submit","job_id":"stable-one","after_row_id":0,"limit":1}`);different.State!="conflict"{t.Fatalf("scheduled replay changed inputs: %v",different)}
		assertDisposalDB(t,l,"settled",127,"auto_settle",1)
		s.Close()
		return nil
	}))
	must(withReleaseResources(ctx,state,secrets,"admin.password",func(l *ledger,_ *releaseCredentials)error{
		must(l.activateScheduledJobs(ctx))
		s,err:=startScheduledDisposition(ctx,l,privateDispositionConfig{directory:dir,operatorUID:uint32(os.Geteuid())},true)
		must(err);defer s.Close()
		if old:=call(query("stable-one"));old.State!="completed"||old.Settled!=1{t.Fatalf("receipt lost after reopening ledger: %v",old)}
		assertDisposalDB(t,l,"settled",127,"auto_settle",1)
		return nil
	}))
}
