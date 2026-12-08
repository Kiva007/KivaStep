package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

func main() {
	socket := flag.String("socket", "", "Unix socket in an existing user-owned 0700 directory")
	upstream := flag.String("mock", "", "literal loopback HTTPS mock host:port")
	ca := flag.String("mock-ca", "", "local mock TLS CA PEM")
	first := flag.Duration("first-event", 100*time.Second, "first event hard deadline for Step-5/Preview")
	idle := flag.Duration("read-idle", 15*time.Second, "idle timeout between upstream reads after first event")
	connect := flag.Duration("connect", 15*time.Second, "TCP/TLS connect timeouts")
	flag.Parse()
	if *socket == "" || !filepath.IsAbs(*socket) || *upstream == "" || *ca == "" {
		log.Fatal("requires absolute -socket, local -mock and -mock-ca")
	}
	parent := filepath.Dir(*socket)
	info, err := os.Lstat(parent)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 ||
		info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		log.Fatal("socket parent must be a private user-owned directory")
	}
	pem, err := os.ReadFile(*ca)
	if err != nil {
		log.Fatal("could not read local mock certificate")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		log.Fatal("invalid mock CA PEM")
	}
	t, err := chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: *upstream, MockKey: "kiva-mock-upstream-token",
		FirstEvent: *first, Idle: *idle, Connect: *connect,
		TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
	})
	if err != nil {
		log.Fatal(err)
	}
	syscall.Umask(0077)
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: *socket, Net: "unix"})
	if err != nil {
		log.Fatal("could not start isolated Unix listener")
	}
	defer l.Close()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sig)
	go func() { <-sig; _ = l.Close() }()
	var active sync.WaitGroup
	// Never let malformed local consumers grow unbounded goroutines.
	slots := make(chan struct{}, 16)
	for {
		c, err := l.AcceptUnix()
		if err != nil {
			break
		}
		select {
		case slots <- struct{}{}:
		default:
			_ = c.Close()
			continue
		}
		active.Add(1)
		go func() {
			defer active.Done()
			defer func() { <-slots }()
			t.ServeDemoWorker(c)
		}()
	}
	// Returning after a finite drain closes remaining connections on
	// process exit; Python classifies IPC EOF separately, without replay.
	done := make(chan struct{})
	go func() { active.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(110 * time.Second):
	}
}
