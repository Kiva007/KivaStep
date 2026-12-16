//go:build linux

package stateproof

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const privateDispositionBasename = "disposition.sock"
const privateDispositionMaxRequest = 1024

var errPrivateDisposition = errors.New("invalid private disposition socket ownership or configuration")
var errPrivateDispositionInput = errors.New("invalid private disposition command")

type privateDispositionConfig struct {
	directory string
	operatorUID uint32
	groupGID uint32
}

type privateDispositionService struct {
	listener *net.UnixListener
	done chan struct{}
	stopOnce sync.Once
	active atomic.Bool
	accepted atomic.Uint64
	cancel func() bool
}

// The owning release entry must call Wait/Close before it returns from
// withReleaseInputs. This listener never opens another SQLite ledger.
func startPrivateDisposition(ctx context.Context, l *ledger, cfg privateDispositionConfig) (*privateDispositionService,error) {
	return startPrivateUnix(ctx,l,cfg,privateDispositionBasename,true,servePrivateDispositionConn)
}

func startPrivateUnix(ctx context.Context,l *ledger,cfg privateDispositionConfig,basename string,requireIdentity bool,
	serve func(context.Context,*ledger,*net.UnixConn,uint32))(*privateDispositionService,error) {
	uid:=uint32(os.Geteuid())
	if uid==0 || cfg.operatorUID==0 || l==nil||l.db==nil|| (requireIdentity && l.db.verifyIdentity==nil) || ctx.Err()!=nil || serve==nil {
		return nil,errPrivateDisposition
	}
	if l.db.verifyIdentity!=nil{if err:=l.db.verifyIdentity();err!=nil{return nil,err}}
	d,di,err:=releaseOpenDir(cfg.directory)
	if err!=nil{return nil,errPrivateDisposition}
	defer d.Close()
	st,ok:=di.Sys().(*syscall.Stat_t)
	local:=cfg.operatorUID==uid
	if !ok || !releaseOwner(di,uid,false) ||
		(local && di.Mode().Perm()!=0o700) ||
		(!local && (cfg.groupGID==0||st.Gid!=cfg.groupGID||di.Mode().Perm()!=0o750)){
		return nil,errPrivateDisposition
	}
	path:=filepath.Join(cfg.directory,basename)
	if _,err:=os.Lstat(path);!os.IsNotExist(err){return nil,errPrivateDisposition}
	if !releaseSame(cfg.directory,di){return nil,errPrivateDisposition}
	ln,err:=net.ListenUnix("unix",&net.UnixAddr{Name:path,Net:"unix"})
	if err!=nil{return nil,errPrivateDisposition}
	ln.SetUnlinkOnClose(false)
	initial,err:=os.Lstat(path)
	if err!=nil||initial.Mode()&os.ModeSocket==0||!releaseOwner(initial,uid,true){
		ln.Close()
		return nil,errPrivateDisposition
	}
	removeOwned:=func(){
		now,err:=os.Lstat(path)
		if err==nil&&os.SameFile(now,initial)&&now.Mode()&os.ModeSocket!=0{_ = os.Remove(path)}
	}
	configured:=false
	defer func(){if !configured{ln.Close();removeOwned()}}()
	perm:=os.FileMode(0o600)
	if !local{
		if err:=os.Lchown(path,-1,int(cfg.groupGID));err!=nil{return nil,errPrivateDisposition}
		perm=0o660
	}
	if err:=os.Chmod(path,perm);err!=nil{return nil,errPrivateDisposition}
	current,err:=os.Lstat(path)
	if err!=nil||!os.SameFile(current,initial)||current.Mode().Perm()!=perm||!releaseSame(cfg.directory,di){
		return nil,errPrivateDisposition
	}
	s:=&privateDispositionService{listener:ln,done:make(chan struct{})}
	s.cancel=context.AfterFunc(ctx,func(){_ = ln.Close()})
	go func(){
		defer close(s.done)
		defer removeOwned()
		defer ln.Close()
		for{
			conn,err:=ln.AcceptUnix()
			if err!=nil{return}
			if ctx.Err()!=nil{conn.Close();return}
			s.active.Store(true)
			s.accepted.Add(1)
			serve(context.WithoutCancel(ctx),l,conn,cfg.operatorUID)
			s.active.Store(false)
		}
	}()
	configured=true
	return s,nil
}

func (s *privateDispositionService) Close(){
	s.stopOnce.Do(func(){s.cancel();_ = s.listener.Close()})
	// An accepted action finishes on a bounded detached context before
	// the resource factory is allowed to release either writer lock.
	<-s.done
}

func privateDispositionPeer(conn *net.UnixConn, allowed uint32) bool{
	raw,err:=conn.SyscallConn()
	if err!=nil{return false}
	var creds *syscall.Ucred
	var peerErr error
	if err:=raw.Control(func(fd uintptr){
		creds,peerErr=syscall.GetsockoptUcred(int(fd),syscall.SOL_SOCKET,syscall.SO_PEERCRED)
	});err!=nil{return false}
	return peerErr==nil&&creds!=nil&&creds.Uid==allowed
}

func parsePrivateDisposition(line []byte)(string,error){
	dec:=json.NewDecoder(bytes.NewReader(line))
	begin,err:=dec.Token()
	if err!=nil||begin!=json.Delim('{'){return "",errPrivateDispositionInput}
	fields:=map[string]string{}
	for dec.More(){
		key,err:=dec.Token()
		name,ok:=key.(string)
		if err!=nil||!ok||name!="op"&&name!="request_id"{return "",errPrivateDispositionInput}
		if _,exists:=fields[name];exists{return "",errPrivateDispositionInput}
		var value string
		if dec.Decode(&value)!=nil{return "",errPrivateDispositionInput}
		fields[name]=value
	}
	end,err:=dec.Token()
	if err!=nil||end!=json.Delim('}')||dec.Decode(new(any))!=io.EOF ||
		len(fields)!=2 || fields["op"]!="manual" || !manualDisposalID.MatchString(fields["request_id"]){
		return "",errPrivateDispositionInput
	}
	return fields["request_id"],nil
}

type privateDispositionReply struct {
	State string `json:"state"`
	Reason string `json:"reason"`
	Credits int64 `json:"credits,omitempty"`
}

func servePrivateDispositionConn(base context.Context,l *ledger,conn *net.UnixConn,allowed uint32){
	defer conn.Close()
	write:=func(out privateDispositionReply){
		_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
		_ = json.NewEncoder(conn).Encode(out)
	}
	if !privateDispositionPeer(conn,allowed){
		write(privateDispositionReply{State:"denied",Reason:"peer_not_authorized"})
		return
	}
	_ = conn.SetReadDeadline(time.Now().Add(3*time.Second))
	line,err:=bufio.NewReader(io.LimitReader(conn,privateDispositionMaxRequest+1)).ReadBytes('\n')
	if err!=nil||len(line)>privateDispositionMaxRequest{
		write(privateDispositionReply{State:"denied",Reason:"invalid_request"})
		return
	}
	id,err:=parsePrivateDisposition(line)
	if err!=nil{
		write(privateDispositionReply{State:"denied",Reason:"invalid_request"})
		return
	}
	ctx,cancel:=context.WithTimeout(base,12*time.Second)
	defer cancel()
	out,err:=l.applyManualDisposal(ctx,id)
	if err!=nil{
		write(privateDispositionReply{State:"unavailable",Reason:"disposition_failed"})
		return
	}
	write(privateDispositionReply{State:out.state,Reason:out.reason,Credits:out.credits})
}
