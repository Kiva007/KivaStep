//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testPrivateUnixDisposition(t *testing.T) {
	ctx:=context.Background()
	legacy,state:=fixture(t)
	must:=func(err error){t.Helper();if err!=nil{t.Fatal(err)}}
	must(os.Chmod(state,0o700))
	dbPath:=filepath.Join(state,"state.sqlite")
	must(os.Chmod(dbPath,0o600))
	one:=int64(1000)
	seedDisposalTimeout(t,legacy,true,&one,nil,validDisposalProbe())
	legacy.now=func()time.Time{return instant(disposalFixturePrior)}
	seedTrackedDispatch(t,legacy,dispatchProofArmed)
	_,err:=legacy.armDispatch(ctx,dispatchProofArmed)
	must(err)
	for _,lock:=range []string{legacyGatewayLock,syntheticWriterLock}{
		must(os.WriteFile(filepath.Join(state,lock),nil,0o600))
	}
	secrets:=t.TempDir()
	must(os.Chmod(secrets,0o700))
	must(os.WriteFile(filepath.Join(secrets,"stepfun.key"),[]byte("unit-private-disposition-provider"),0o600))
	must(os.WriteFile(filepath.Join(secrets,"admin.password"),[]byte("unit-private-disposition-operator"),0o600))
	must(os.WriteFile(filepath.Join(secrets,"key-encryption.key"),bytes.Repeat([]byte{13},32),0o600))
	socketDir,err:=os.MkdirTemp("/tmp","kivastep-disposition-")
	must(err)
	defer os.RemoveAll(socketDir)
	sock:=filepath.Join(socketDir,privateDispositionBasename)
	request:=func(payload string)privateDispositionReply{
		t.Helper()
		c,err:=net.DialTimeout("unix",sock,time.Second)
		must(err)
		defer c.Close()
		must(c.SetDeadline(time.Now().Add(5*time.Second)))
		if payload!=""{_,err=io.WriteString(c,payload);must(err)}
		var outcome privateDispositionReply
		if err:=json.NewDecoder(c).Decode(&outcome);err!=nil{t.Fatalf("private disposition reply: %v",err)}
		return outcome
	}
	do:=func(id string)string{return "{\"op\":\"manual\",\"request_id\":\""+id+"\"}\n"}
	absent:=func(){t.Helper();if _,err:=os.Lstat(sock);!os.IsNotExist(err){t.Fatalf("socket not removed: %v",err)}}
	must(withReleaseResources(ctx,state,secrets,"admin.password",func(l *ledger,_ *releaseCredentials)error{
		must(l.recoverSynthetic(ctx))
		uid,gid:=uint32(os.Geteuid()),uint32(os.Getegid())
		must(os.Chmod(socketDir,0o750))
		denied,err:=startPrivateDisposition(ctx,l,privateDispositionConfig{directory:socketDir,operatorUID:uid+1,groupGID:gid})
		must(err)
		reply:=request("")
		denied.Close()
		absent()
		if reply.State!="denied"||reply.Reason!="peer_not_authorized"{t.Fatalf("foreign configured peer accepted: %v",reply)}

		must(os.Chmod(socketDir,0o700))
		service,err:=startPrivateDisposition(ctx,l,privateDispositionConfig{directory:socketDir,operatorUID:uid})
		must(err)
		defer service.Close()
		info,err:=os.Stat(sock)
		must(err)
		if info.Mode().Perm()!=0o600||info.Mode()&os.ModeSocket==0{t.Fatal("private socket mode unsafe")}
		if duplicate,err:=startPrivateDisposition(ctx,l,privateDispositionConfig{directory:socketDir,operatorUID:uid});err==nil{
			duplicate.Close()
			t.Fatal("listener replaced established Unix path")
		}
		for _,bad:=range []string{
			"{\"op\":\"manual\",\"request_id\":\"x\",\"request_id\":\"y\"}\n",
			"{\"op\":\"manual\",\"request_id\":\"x\",\"uid\":1001}\n",
			"{\"op\":\"manual\",\"request_id\":\"x\",\"credits\":127}\n",
			"{\"op\":\"periodic\",\"request_id\":\"x\"}\n",
			strings.Repeat("x",privateDispositionMaxRequest)+"\n",
		}{
			if out:=request(bad);out.State!="denied"||out.Reason!="invalid_request"{t.Fatalf("unbounded or malformed command accepted: %v",out)}
		}
		assertDisposalDB(t,l,"unknown",0,"manual_settle",0)
		if out:=request(do(dispatchProofArmed));out.State!="review"||out.Credits!=0{t.Fatalf("ambiguous dispatch moved over the socket: %v",out)}
		if out:=request(do(timeoutFixtureID));out.State!="settled"||out.Credits!=127{t.Fatalf("expected one evidence-backed disposition: %v",out)}
		if out:=request(do(timeoutFixtureID));out.State!="unchanged"||out.Credits!=0{t.Fatalf("retry was not idempotent: %v",out)}
		assertDisposalDB(t,l,"settled",127,"manual_settle",1)
		var retained int64
		if err:=l.db.QueryRowContext(ctx,"SELECT reserved FROM requests WHERE id=? AND status='unknown'",dispatchProofArmed).Scan(&retained);err!=nil||retained<=0{
			t.Fatalf("dispatched hold not preserved: %v",err)
		}
		// Prove that close does not release the socket/lifecycle while an
		// authorized command has been accepted but still awaits its final byte.
		acceptedBefore:=service.accepted.Load()
		pending,err:=net.DialTimeout("unix",sock,time.Second)
		must(err)
		defer pending.Close()
		must(pending.SetDeadline(time.Now().Add(4*time.Second)))
		_,err=io.WriteString(pending,strings.TrimSuffix(do(timeoutFixtureID),"\n"))
		must(err)
		deadline:=time.Now().Add(time.Second)
		admitted:=func()bool{return service.accepted.Load()>acceptedBefore&&service.active.Load()}
		for !admitted() && time.Now().Before(deadline) {time.Sleep(5*time.Millisecond)}
		if !admitted(){t.Fatal("socket did not admit the drain witness")}
		drained:=make(chan struct{})
		go func(){service.Close();close(drained)}()
		select{
		case <-drained:t.Fatal("socket closed before admitted transaction drained")
		case <-time.After(50*time.Millisecond):
		}
		_,err=io.WriteString(pending,"\n");must(err)
		var drainedReply privateDispositionReply
		must(json.NewDecoder(pending).Decode(&drainedReply))
		if drainedReply.State!="unchanged"{t.Fatalf("accepted shutdown retry did not finish: %v",drainedReply)}
		select{
		case <-drained:
		case <-time.After(2*time.Second):t.Fatal("socket failed to close after admitted transaction")
		}
		absent()
		return nil
	}))
}
