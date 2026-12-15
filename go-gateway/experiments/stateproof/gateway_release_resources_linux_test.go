//go:build linux

package stateproof

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func testReleaseResourceFactory(t *testing.T) {
	const (
		providerA="unit-alpha-provider-credential"
		providerB="unit-rotated-provider-credential"
		adminName="admin.password"
		adminPassword="unit-private-admin-credential"
	)
	ctx:=context.Background()
	state,secrets:=t.TempDir(),t.TempDir()
	oracle(t,"seed",state)
	must:=func(err error){t.Helper();if err!=nil{t.Fatal(err)}}
	must(os.Chmod(state,0o700))
	must(os.Chmod(secrets,0o700))
	dbPath:=filepath.Join(state,"state.sqlite")
	must(os.Chmod(dbPath,0o600))
	for _,lock:=range []string{legacyGatewayLock,syntheticWriterLock}{
		must(os.WriteFile(filepath.Join(state,lock),nil,0o600))
	}
	// The loader is not a fixture-token or marker bypass. Test the real
	// resource path against a stand-in with no synthetic sentinel or keys.
	must(os.Remove(filepath.Join(state,".kivastep-stateproof")))
	providerPath:=filepath.Join(secrets,"stepfun.key")
	adminPath:=filepath.Join(secrets,adminName)
	aeadPath:=filepath.Join(secrets,"key-encryption.key")
	var rawAEAD [32]byte
	for i:=range rawAEAD{rawAEAD[i]=byte(i*17)}
	must(os.WriteFile(providerPath,[]byte(" \n"+providerA+"\t\n"),0o600))
	must(os.WriteFile(adminPath,[]byte(adminPassword+"\n"),0o400))
	must(os.WriteFile(aeadPath,rawAEAD[:],0o600))
	callbackCalls:=0
	for _,name:=range []string{legacyGatewayLock,syntheticWriterLock}{
		lock,err:=os.Open(filepath.Join(state,name))
		must(err)
		must(syscall.Flock(int(lock.Fd()),syscall.LOCK_EX|syscall.LOCK_NB))
		err=withReleaseResources(ctx,state,filepath.Join(secrets,"missing"),adminName,func(*ledger,*releaseCredentials)error{
			callbackCalls++
			return nil
		})
		must(lock.Close())
		if !errors.Is(err,errReleaseWriter)||callbackCalls!=0{
			t.Fatalf("writer lock %s did not fail before credential access: %v",name,err)
		}
	}

	reject:=func(want error){
		t.Helper()
		err:=withReleaseResources(ctx,state,secrets,adminName,func(*ledger,*releaseCredentials)error{
			callbackCalls++
			return nil
		})
		if !errors.Is(err,want)||callbackCalls!=0{t.Fatalf("unexpected resource refusal: %v",err)}
	}
	must(os.WriteFile(dbPath+"-journal",nil,0o600))
	reject(errReleaseLayout)
	must(os.Remove(dbPath+"-journal"))
	must(os.Chmod(adminPath,0o644))
	reject(errReleaseCredential)
	must(os.Chmod(adminPath,0o400))
	target:=providerPath+".real"
	must(os.Rename(providerPath,target))
	must(os.Symlink(target,providerPath))
	reject(errReleaseCredential)
	must(os.Remove(providerPath))
	must(os.Rename(target,providerPath))
	must(os.WriteFile(aeadPath,[]byte("not-raw-aead"),0o600))
	reject(errReleaseCredential)
	must(os.WriteFile(aeadPath,rawAEAD[:],0o600))

	before,err:=os.Stat(dbPath)
	must(err)
	must(withReleaseResources(ctx,state,secrets,adminName,func(l *ledger,c *releaseCredentials)error{
		callbackCalls++
		if c.adminPassword!=adminPassword || c.aead!=rawAEAD{t.Fatal("release credential encoding mismatch")}
		provider,err:=c.loadProvider(ctx)
		must(err)
		if provider!=providerA{t.Fatal("release provider trim mismatch")}
		swap:=filepath.Join(secrets,"next-provider")
		must(os.WriteFile(swap,[]byte(providerB+"\n"),0o600))
		must(os.Rename(swap,providerPath))
		provider,err=c.loadProvider(ctx)
		must(err)
		if provider!=providerB{t.Fatal("release provider rotation reused old content")}
		must(os.Remove(providerPath))
		if provider,err=c.loadProvider(ctx);!errors.Is(err,errReleaseCredential)||provider!=""{t.Fatal("release provider missing did not fail closed")}
		for _,name:=range []string{legacyGatewayLock,syntheticWriterLock}{
			compete,err:=os.Open(filepath.Join(state,name));must(err)
			err=syscall.Flock(int(compete.Fd()),syscall.LOCK_EX|syscall.LOCK_NB)
			must(compete.Close())
			if !errors.Is(err,syscall.EWOULDBLOCK){t.Fatalf("callback does not own lock %s: %v",name,err)}
		}
		var historical, created int
		must(l.db.QueryRowContext(ctx,"SELECT consumed FROM requests WHERE id='prior'").Scan(&historical))
		must(l.db.QueryRowContext(ctx,"SELECT COUNT(*) FROM sqlite_schema WHERE name='go_dispatch'").Scan(&created))
		if historical!=10||created!=0{t.Fatal("loader implicitly changed data or schema")}
		image,err:=os.ReadFile(dbPath);must(err)
		old:=dbPath+".old"
		must(os.Rename(dbPath,old))
		must(os.WriteFile(dbPath,image,0o600))
		if err:=l.db.QueryRowContext(ctx,"SELECT 1").Scan(&created);!errors.Is(err,errReleaseLayout){
			t.Fatalf("SQLite accepted a substituted inode: %v",err)
		}
		must(os.Remove(dbPath))
		must(os.Rename(old,dbPath))
		must(l.db.QueryRowContext(ctx,"SELECT consumed FROM requests WHERE id='prior'").Scan(&historical))
		if historical!=10{t.Fatal("original ledger history changed")}
		return nil
	}))
	after,err:=os.Stat(dbPath)
	must(err)
	if callbackCalls!=1||!os.SameFile(before,after){t.Fatal("release resource callback did not hold the original DB")}
	if _,err:=os.Stat(providerPath);!os.IsNotExist(err){t.Fatal("test provider replacement not removed")}
	if !bytes.Equal(rawAEAD[:], mustReadReleaseTestFile(t,aeadPath)){t.Fatal("AEAD file changed on read")}
}

func mustReadReleaseTestFile(t *testing.T,path string)[]byte{
	t.Helper()
	b,err:=os.ReadFile(path)
	if err!=nil{t.Fatal(err)}
	return b
}
