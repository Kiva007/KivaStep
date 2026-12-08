package stateproof

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// Test-only UID check. The prototype has no Unix listener or authenticated
// connection entrypoint in a built service. Caller checks filesystem modes.
func unixFixturePeer(conn *net.UnixConn, uid uint32) bool {
	fd, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	match := false
	err = fd.Control(func(n uintptr) {
		cred, err := syscall.GetsockoptUcred(int(n), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
		match = err == nil && cred.Uid == uid
	})
	return err == nil && match
}

func TestStateRPCNativeUnixPathAndPeer(t *testing.T) {
	rpc, _ := rpcFixture(t, 2*time.Second)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state.sock")
	addr := &net.UnixAddr{Name: path, Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
		t.Skip("sandbox disallows AF_UNIX; run on isolation host")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Lstat(path)
	if err != nil || file.Mode()&os.ModeSocket == 0 || file.Mode().Perm() != 0600 ||
		file.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		t.Fatal("test socket is not private")
	}
	uid := uint32(os.Geteuid())
	for _, allow := range []bool{false, true} {
		client, err := net.DialUnix("unix", nil, addr)
		if err != nil {
			t.Fatal(err)
		}
		server, err := listener.AcceptUnix()
		if err != nil {
			client.Close()
			t.Fatal(err)
		}
		if !unixFixturePeer(client, uid) {
			client.Close()
			server.Close()
			t.Fatal("client peer did not match expected UID")
		}
		target := uid
		if !allow {
			target ^= 1
		}
		go func() {
			if !unixFixturePeer(server, target) {
				server.Close()
				return
			}
			rpc.serve(server)
		}()
		reply, err := rpcTransfer(client, "auth", map[string]string{"token": "ksm_fixture_x"})
		if !allow && err == nil {
			t.Fatal("unexpected UID received protocol ack and result")
		}
		if allow && (err != nil || reply.Member != "member-x") {
			t.Fatal("private Unix peer could not authenticate")
		}
	}
}
