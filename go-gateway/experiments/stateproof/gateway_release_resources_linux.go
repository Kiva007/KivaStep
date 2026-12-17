//go:build linux

package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"
)

const releaseAuthorityDir = "/run/kivastep-release"
const releaseAuthorityFile = "enabled"
const releaseAuthorityContents = "KivaStep Go production activation v1\n"

var errReleaseAuthority = errors.New("production activation requires a separately installed root authority marker")
var errReleaseLayout = errors.New("invalid release state or credential layout")
var errReleaseWriter = errors.New("release writer exclusion is not established")
var errReleaseCredential = errors.New("invalid release credential")

type releaseCredentials struct {
	adminPassword string
	aead [32]byte
	loadProvider func(context.Context)(string,error)
}

// This is the production resource authority. The
// caller must complete the writer/scheduler handoff before the root marker
// is installed, and supply a callback that owns the complete serve/drain
// lifecycle. A separate private operator channel must own manual disposal.
func withReleaseInputs(ctx context.Context, cfg DeploymentConfig, work func(*ledger,*releaseCredentials)error) error {
	if os.Geteuid() == 0 || cfg.Mode != "release" || !cfg.valid() || !hasReleaseAuthority() {
		return errReleaseAuthority
	}
	if !hasReleaseMarker(legacyFenceFile,legacyFenceContents) { return errReleaseLegacyFence }
	if cfg.Release.OperatorUID == 0 || cfg.Release.OperatorGID == 0 { return errPrivateDisposition }
	return withReleaseResources(ctx, cfg.Release.StateDir, cfg.Release.CredentialsDir,
		filepath.Base(cfg.Release.AdminFile), work)
}

func hasReleaseAuthority() bool { return hasReleaseMarker(releaseAuthorityFile,releaseAuthorityContents) }

func hasReleaseMarker(name,contents string) bool {
	dir, info, err := releaseOpenDir(releaseAuthorityDir)
	if err != nil {
		return false
	}
	defer dir.Close()
	if !releaseOwner(info, 0, false) || info.Mode().Perm() != 0o755 {
		return false
	}
	file, st, err := releaseOpenFile(dir,name)
	if err != nil {
		return false
	}
	defer file.Close()
	if !releaseOwner(st, 0, true) || st.Mode().Perm() != 0o444 || st.Size() != int64(len(contents)) {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(len(contents))+1))
	return err == nil && string(data) == contents
}

func releaseOwner(info os.FileInfo, uid uint32, oneLink bool) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Uid == uid && (!oneLink || st.Nlink == 1) &&
		info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) == 0
}

func releaseOpenDir(path string) (*os.File, os.FileInfo, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, nil, errReleaseLayout
	}
	if real, err := filepath.EvalSymlinks(path); err != nil || real != path {
		return nil, nil, errReleaseLayout
	}
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, errReleaseLayout
	}
	dir := os.NewFile(uintptr(fd), "release-directory")
	info, err := dir.Stat()
	current, currentErr := os.Lstat(path)
	if err != nil || currentErr != nil || !info.IsDir() || !os.SameFile(info,current) {
		dir.Close()
		return nil, nil, errReleaseLayout
	}
	return dir, info, nil
}

func releaseOpenFile(dir *os.File, name string) (*os.File, os.FileInfo, error) {
	if name == "" || name == "." || name == ".." || filepath.Base(name) != name {
		return nil, nil, errReleaseLayout
	}
	fd, err := syscall.Openat(int(dir.Fd()), name,
		syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_NOCTTY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, errReleaseLayout
	}
	f := os.NewFile(uintptr(fd), "release-file")
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		f.Close()
		return nil, nil, errReleaseLayout
	}
	return f, info, nil
}

func releaseSame(path string, expected os.FileInfo) bool {
	info, err := os.Lstat(path)
	if err != nil || !os.SameFile(info, expected) || info.Mode() != expected.Mode() {
		return false
	}
	now, ok := info.Sys().(*syscall.Stat_t)
	old, oldOK := expected.Sys().(*syscall.Stat_t)
	return ok && oldOK && now.Uid == old.Uid && now.Gid == old.Gid && now.Nlink == old.Nlink
}

func readReleaseCredential(dir *os.File, name string, limit int64, uid, gid uint32) ([]byte,error) {
	f, info, err := releaseOpenFile(dir,name)
	if err != nil {
		return nil,errReleaseCredential
	}
	defer f.Close()
	st, ok := info.Sys().(*syscall.Stat_t)
	mode := info.Mode().Perm()
	validMode := mode == 0o400 || mode == 0o600 ||
		(ok && st.Uid == 0 && st.Gid == gid && (mode == 0o440 || mode == 0o640))
	if !ok || !validMode || !releaseOwner(info, st.Uid, true) ||
		(st.Uid != 0 && st.Uid != uid) || info.Size() <= 0 || info.Size() > limit {
		return nil,errReleaseCredential
	}
	buf,err := io.ReadAll(io.LimitReader(f,limit+1))
	if err != nil || int64(len(buf)) != info.Size() {
		clear(buf)
		return nil,errReleaseCredential
	}
	return buf,nil
}

func pythonSecretText(bytes []byte) (string,error) {
	if !utf8.Valid(bytes) {
		return "",errReleaseCredential
	}
	value := strings.TrimFunc(string(bytes),func(r rune)bool{return unicode.IsSpace(r)||0x1c<=r&&r<=0x1f})
	if value=="" || strings.ContainsAny(value,"\x00\r\n") {
		return "",errReleaseCredential
	}
	return value,nil
}

// withReleaseResources is deliberately private. Tests exercise the same
// code with disposable paths; only withReleaseInputs may authorize fixed
// production paths. Both pre-existing writer locks remain held until work
// returns; either lock rejecting means no state or credentials open.
func withReleaseResources(ctx context.Context, state, secrets, adminName string,
	work func(*ledger,*releaseCredentials)error) error {
	if os.Geteuid()==0 || state==secrets || !validReleaseBasename(adminName) || work==nil {
		return errReleaseLayout
	}
	if err:=ctx.Err();err!=nil{return err}
	uid,gid:=uint32(os.Geteuid()),uint32(os.Getegid())
	d,di,err:=releaseOpenDir(state)
	if err!=nil{return err}
	defer d.Close()
	if !releaseOwner(di,uid,false) || di.Mode().Perm()!=0o700 {return errReleaseLayout}
	type identity struct{ path string; info os.FileInfo }
	held:=[]identity{{state,di}}
	for _,name:=range []string{legacyGatewayLock,syntheticWriterLock}{
		f,info,err:=releaseOpenFile(d,name)
		if err!=nil{return errReleaseWriter}
		defer f.Close()
		if !releaseOwner(info,uid,true)||info.Mode().Perm()!=0o600||info.Size()!=0{return errReleaseWriter}
		if err:=lockFixtureWriter(ctx,f);err!=nil{
			if errors.Is(err,errSyntheticWriterBusy){return errReleaseWriter}
			return err
		}
		held=append(held,identity{filepath.Join(state,name),info})
	}
	if err:=ctx.Err();err!=nil{return err}
	for _,id:=range held{if !releaseSame(id.path,id.info){return errReleaseLayout}}

	f,dbInfo,err:=releaseOpenFile(d,"state.sqlite")
	if err!=nil{return err}
	defer f.Close()
	if !releaseOwner(dbInfo,uid,true)||dbInfo.Mode().Perm()!=0o600{return errReleaseLayout}
	dbPath:=filepath.Join(state,"state.sqlite")
	held=append(held,identity{dbPath,dbInfo})
	for _,suffix:=range []string{"-wal","-shm","-journal"}{
		// Do not cause implicit crash replay while checking a handoff.
		// Drain or recover the legacy DB before trying activation.
		if _, err:=os.Lstat(dbPath+suffix);!os.IsNotExist(err){return errReleaseLayout}
	}

	keys, keyDirInfo,err:=releaseOpenDir(secrets)
	if err!=nil{return errReleaseCredential}
	defer keys.Close()
	ks,ok:=keyDirInfo.Sys().(*syscall.Stat_t)
	if !ok || !releaseOwner(keyDirInfo,ks.Uid,false) ||
		(ks.Uid!=uid && ks.Uid!=0) ||
		(keyDirInfo.Mode().Perm()!=0o700 && !(keyDirInfo.Mode().Perm()==0o750&&ks.Gid==gid)){
		return errReleaseCredential
	}
	verifyIdentity:=func()error{
		for _,id:=range held{if !releaseSame(id.path,id.info){return errReleaseLayout}}
		return nil
	}
	loadProvider:=func(ctx context.Context)(string,error){
		if err:=ctx.Err();err!=nil{return "",err}
		if !releaseSame(secrets,keyDirInfo){return "",errReleaseCredential}
		bytes,err:=readReleaseCredential(keys,"stepfun.key",1024,uid,gid)
		if err!=nil{return "",err}
		defer clear(bytes)
		value,err:=pythonSecretText(bytes)
		if err!=nil{return "",err}
		// Match the pinned fixed Step Plan transport contract. Do not
		// silently accept a key that the actual adapter would reject.
		if len(value)<20 || len(value)>512{return "",errReleaseCredential}
		for _,ch:=range value {
			if ch>='a'&&ch<='z'||ch>='A'&&ch<='Z'||ch>='0'&&ch<='9'||strings.ContainsRune("_.+=/-",ch){continue}
			return "",errReleaseCredential
		}
		return value,nil
	}
	if _,err:=loadProvider(ctx);err!=nil{return err}
	rawAdmin,err:=readReleaseCredential(keys,adminName,1024,uid,gid)
	if err!=nil{return err}
	defer clear(rawAdmin)
	admin,err:=pythonSecretText(rawAdmin)
	if err!=nil||utf8.RuneCountInString(admin)<20||len(admin)>200{return errReleaseCredential}
	rawAEAD,err:=readReleaseCredential(keys,"key-encryption.key",32,uid,gid)
	if err!=nil{return err}
	defer clear(rawAEAD)
	if len(rawAEAD)!=32{return errReleaseCredential}
	c:=releaseCredentials{adminPassword:admin, loadProvider:loadProvider}
	copy(c.aead[:],rawAEAD)
	defer clear(c.aead[:])
	clear(rawAdmin)
	clear(rawAEAD)
	tz,err:=time.LoadLocation("Asia/Shanghai")
	if err!=nil{return err}
	l:=&ledger{db:&sqlite{file:dbPath,busyMS:int(defaultBusy.Milliseconds()),verifyIdentity:verifyIdentity},
		now:time.Now,newID:randomID,shTZ:tz}
	if err:=checkReleaseStateSchema(ctx,l);err!=nil{return err}
	return work(l,&c)
}

func checkReleaseStateSchema(ctx context.Context,l *ledger)error{
	db,err:=l.db.connect(ctx)
	if err!=nil{return err}
	defer db.close()
	var version,source string
	if err:=db.sqlQuery(ctx,"SELECT sqlite_version(),sqlite_source_id()").Scan(&version,&source);err!=nil||version!=pinnedVersion||source!=pinnedSourceID{return errReleaseLayout}
	for _,table:=range releaseLegacyTables{
		var typ string
		if err:=db.sqlQuery(ctx,"SELECT type FROM main.sqlite_schema WHERE name=?",table.name).Scan(&typ);err!=nil||typ!="table"{return errReleaseLayout}
		var ignored int
		if err:=db.sqlQuery(ctx,"SELECT "+table.columns+" FROM main."+table.name+" LIMIT 0").Scan(&ignored);err!=sql.ErrNoRows{return errReleaseLayout}
	}
	var present int
	if err:=db.sqlQuery(ctx,releaseRequiredMigrations).Scan(&present);err!=nil||present!=5{return errReleaseLayout}
	var kind,name,definition string
	err=db.sqlQuery(ctx,"SELECT type,name,COALESCE(sql,'') FROM main.sqlite_schema WHERE name='go_dispatch' COLLATE NOCASE").Scan(&kind,&name,&definition)
	if err!=sql.ErrNoRows&&(err!=nil||!validDispatchDefinition(kind,name,definition)){return errReleaseLayout}
	return nil
}
