package chat

import (
	"errors"
	"net"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestProductionWorkerPinned(t *testing.T) {
	w := NewStepPlanWorker()
	tr := w.transport
	if tr.endpoint != "https://api.stepfun.com/step_plan/v1/chat/completions" ||
		tr.messagesEndpoint != "https://api.stepfun.com/step_plan/v1/messages" ||
		tr.ttsEndpoint != "https://api.stepfun.com/step_plan/v1/audio/speech" ||
		tr.asrEndpoint != "https://api.stepfun.com/step_plan/v1/audio/asr/sse" || tr.asrTimeout != 15*time.Second || tr.ttsTimeout != 15*time.Second ||
		tr.tlsConfig.InsecureSkipVerify || tr.tlsConfig.ServerName != "api.stepfun.com" ||
		tr.tlsConfig.RootCAs != nil || tr.step5First != 100*time.Second || tr.idle != 15*time.Second ||
		tr.nonstreamDeadline != 110*time.Second || productionHello == fixtureV2Hello ||
		productionNonstreamHello == fixtureV3Hello || productionMessagesStreamHello == fixtureV4Hello ||
		productionMessagesNonstreamHello == fixtureV5Hello || productionTTSHello == fixtureV6Hello || productionASRHello == fixtureV7Hello {
		t.Fatal("official endpoint, system trust and production handshake must be fixed")
	}
}

func TestNativeUnixSameUID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "worker.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
		t.Skip("sandbox disallows native AF_UNIX; rerun on isolation host")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !sameUID(c) || !sameUID(s) {
		t.Fatal("loopback Unix peers are not matched to process UID")
	}
}
