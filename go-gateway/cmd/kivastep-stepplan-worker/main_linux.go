package main

import (
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const directory = "/run/kivastep-go"
const path = directory + "/chat.sock"

func main() {
	if len(os.Args) != 1 {
		log.Fatal("worker does not accept command line arguments")
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 ||
		info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		log.Fatal("worker runtime directory is missing or not private and service-owned")
	}
	syscall.Umask(0077)
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		log.Fatal("could not start private Unix listener; refusing to replace an existing path")
	}
	defer l.Close()
	if err := os.Chmod(path, 0600); err != nil {
		log.Fatal("could not restrict worker socket")
	}

	w := chat.NewStepPlanWorker()
	stop := make(chan os.Signal, 1)
	report := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	signal.Notify(report, syscall.SIGUSR1)
	defer signal.Stop(stop)
	defer signal.Stop(report)
	go func() { <-stop; _ = l.Close() }()
	var active atomic.Int32
	go func() {
		for range report {
			log.Printf("step plan worker sessions_active=%d", active.Load())
		}
	}()
	var jobs sync.WaitGroup
	slots := make(chan struct{}, 16)
	log.Print("step plan worker ready")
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
		jobs.Add(1)
		go func() {
			defer jobs.Done()
			defer func() { active.Add(-1); <-slots }()
			w.ServeUnix(c)
		}()
	}

	// Operators first disable new Go admissions and check for active zero.
	// A premature service stop does not force a Python retry.
	log.Printf("step plan worker stopping sessions_active=%d", active.Load())
	done := make(chan struct{})
	go func() { jobs.Wait(); close(done) }()
	select {
	case <-done:
		log.Print("step plan worker drained")
	case <-time.After(110 * time.Second):
		log.Print("step plan worker drain exceeded")
	}
}
