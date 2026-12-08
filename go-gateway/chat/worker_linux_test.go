package chat

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Launch with go test -c when AF_UNIX itself is restricted by a test
// sandbox. This binary cannot access production and is never shipped.
const fixtureV2Hello = "kivastep/step-plan/offline-test-only/chat/v2"
const fixtureV3Hello = "kivastep/step-plan/offline-test-only/chat_nonstream/v3"
const fixtureV4Hello = "kivastep/step-plan/offline-test-only/messages_stream/v4"
const fixtureV5Hello = "kivastep/step-plan/offline-test-only/messages_nonstream/v5"
const fixtureV6Hello = "kivastep/step-plan/offline-test-only/tts/v6"
const fixtureV7Hello = "kivastep/step-plan/offline-test-only/asr/v7"

const fixtureV8Hello = "kivastep/step-plan/offline-test-only/audio_chat/v8"

func TestWireFixtureRealtimeWorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 9)
}

func TestWireFixtureAudioChatWorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 8)
}

func TestWireFixtureWorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 1)
}

func TestWireFixtureV2WorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 2)
}

func TestWireFixtureV3WorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 3)
}

func TestWireFixtureMessagesWorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 4)
}

func TestWireFixtureTTSWorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 6)
}

func TestWireFixtureASRWorkerProcess(t *testing.T) {
	runFixtureWorkerProcess(t, 7)
}

func runFixtureWorkerProcess(t *testing.T, version int) {
	t.Helper()
	ready := os.Getenv("KIVASTEP_WIRE_TEST_READY")
	if ready == "" {
		t.Skip("standalone Python fixture starts this subprocess")
	}
	ca, err := os.ReadFile(os.Getenv("KIVASTEP_WIRE_TEST_CA"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid fixture CA")
	}
	tr, err := NewLocalTransport(LocalTransportConfig{
		Authority: os.Getenv("KIVASTEP_WIRE_TEST_ORIGIN"), MockKey: "kiva-mock-upstream-token",
		FirstEvent: 300 * time.Millisecond, Idle: 200 * time.Millisecond, Connect: 200 * time.Millisecond,
		TLS: &tls.Config{RootCAs: roots},
	})
	if err != nil {
		t.Fatal(err)
	}
	tr.transport.nonstreamDeadline = 350 * time.Millisecond
	if version == 4 {
		tr.transport.step5First = 400 * time.Millisecond
	}
	tr.transport.ttsTimeout = 300 * time.Millisecond
	tr.transport.asrTimeout = 300 * time.Millisecond
	var rt *realtimeFixture
	if version == 9 {
		rt, err = newRealtimeFixture(os.Getenv("KIVASTEP_WIRE_TEST_ORIGIN"), roots, 350*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
	}
	var l net.Listener
	unixPath := os.Getenv("KIVASTEP_WIRE_TEST_UNIX")
	if unixPath != "" {
		info, statErr := os.Lstat(filepath.Dir(unixPath))
		if !filepath.IsAbs(unixPath) || statErr != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
			t.Fatal("fixture socket path must be in its private temporary directory")
		}
		syscall.Umask(0077)
		l, err = net.Listen("unix", unixPath)
	} else {
		l, err = net.Listen("tcp4", "127.0.0.1:0")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if unixPath != "" {
		if err := os.Chmod(unixPath, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(ready, []byte(l.Addr().String()), 0600); err != nil {
		t.Fatal(err)
	}
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		if unixPath != "" {
			unix, ok := c.(*net.UnixConn)
			if !ok || !sameUID(unix) {
				_ = c.Close()
				continue
			}
		}
		// Distinct test handshake from production; an unmodified production
		// client will never send credentials to this binary.
		switch version {
		case 9:
			go rt.serve(c)
		case 8:
			go serveWorker(c, fixtureV2Hello, tr.transport, "", workerOperations{audioChat: fixtureV8Hello})
		case 7:
			go serveWorker(c, fixtureV2Hello, tr.transport, "", workerOperations{asr: fixtureV7Hello})
		case 6:
			go serveWorker(c, fixtureV2Hello, tr.transport, "", workerOperations{tts: fixtureV6Hello})
		case 4:
			go serveWorker(c, fixtureV2Hello, tr.transport, "",
				workerOperations{chatNonstream: fixtureV3Hello, messagesStream: fixtureV4Hello,
					messagesNonstream: fixtureV5Hello})
		case 3:
			go serveWorker(c, fixtureV2Hello, tr.transport, "", workerOperations{chatNonstream: fixtureV3Hello})
		case 2:
			go serveWorker(c, fixtureV2Hello, tr.transport, "")
		default:
			go tr.ServeDemoWorker(c)
		}
	}
}

func TestWorkerChannelCloseCancelsOrigin(t *testing.T) {
	for _, mode := range []string{"during-headers", "during-next"} {
		t.Run(mode, func(t *testing.T) {
			started, ended := make(chan struct{}), make(chan struct{})
			mock := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(ended)
				_, _ = io.Copy(io.Discard, r.Body)
				if mode == "during-next" {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
				}
				close(started)
				<-r.Context().Done()
			}))
			defer mock.Close()
			tr, err := NewLocalTransport(LocalTransportConfig{
				Authority: strings.TrimPrefix(mock.URL, "https://"), TLS: mock.Client().Transport.(*http.Transport).TLSClientConfig,
				FirstEvent: 3 * time.Second, Idle: time.Second, Connect: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			c, s := net.Pipe()
			defer c.Close()
			go tr.ServeDemoWorker(s)
			_ = c.SetDeadline(time.Now().Add(time.Second))
			body := json.RawMessage(`{"model":"step-5","stream":true}`)
			start, _ := json.Marshal(workerStart{Version: 1, Model: "step-5", Body: body})
			if err := writeWire(c, wireStart, start); err != nil {
				t.Fatal(err)
			}
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("origin did not start")
			}
			if mode == "during-next" {
				k, _, err := readWire(c, 1024)
				if err != nil || k != wireHeaders {
					t.Fatalf("did not observe accepted origin response headers: kind=%d err=%v", k, err)
				}
				if err := writeWire(c, wireNext, nil); err != nil {
					t.Fatal(err)
				}
			}
			c.Close()
			select {
			case <-ended:
			case <-time.After(time.Second):
				t.Fatal("worker did not cancel blocked origin on IPC close")
			}
		})
	}
}

func TestDemoDoesNotAcknowledgeV2(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	go (&LocalTransport{}).ServeDemoWorker(s)
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if err := writeWire(c, wireHello, []byte(productionHello)); err != nil {
		t.Fatal(err)
	}
	k, payload, err := readWire(c, 128)
	if err != nil || k != wireFailure || string(payload) != "go_worker_ipc_failure" {
		t.Fatalf("v1 demo did not fail closed: kind %d error %v", k, err)
	}
}
