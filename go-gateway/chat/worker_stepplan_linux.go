package chat

import (
	"crypto/tls"
	"net"
	"os"
	"syscall"
	"time"
)

// StepPlanWorker is the production transport only. The caller may not
// configure its authority, path, trust bypass, retries, proxy or credentials.
type StepPlanWorker struct {
	transport *chatTransport
}

func NewStepPlanWorker() *StepPlanWorker {
	return &StepPlanWorker{transport: &chatTransport{
		endpoint: stepPlanEndpoint, messagesEndpoint: stepPlanMessagesEndpoint,
		ttsEndpoint: stepPlanTTSEndpoint, asrEndpoint: stepPlanASREndpoint, ttsTimeout: 15 * time.Second, asrTimeout: 15 * time.Second,
		step5First: 100 * time.Second, nonstreamDeadline: 110 * time.Second, idle: 15 * time.Second, dialTimeout: 15 * time.Second,
		tlsConfig: &tls.Config{ServerName: "api.stepfun.com", MinVersion: tls.VersionTLS12},
	}}
}

// ServeUnix requires the same service UID in both directions. Python checks
// owner, file mode and SO_PEERCRED on its side before supplying the key.
func (w *StepPlanWorker) ServeUnix(conn *net.UnixConn) {
	if !sameUID(conn) {
		_ = conn.Close()
		return
	}
	// Messages/TTS/ASR/Audio Chat/Realtime remain isolated candidates. The live binary
	// must not negotiate v4/v5/v6/v7/v8/v9 until separately reviewed.
	serveWorker(conn, productionHello, w.transport, "", workerOperations{
		chatNonstream: productionNonstreamHello,
	})
}

func sameUID(conn *net.UnixConn) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	match := false
	err = raw.Control(func(fd uintptr) {
		peer, err := syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
		match = err == nil && peer.Uid == uint32(os.Geteuid())
	})
	return err == nil && match
}
