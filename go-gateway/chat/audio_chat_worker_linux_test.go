package chat

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const v8Key = "synthetic-provider-fixture-not-a-secret"
const v8Model = "stepaudio-2.5-chat"

func v8Pipe(t *testing.T, tr *chatTransport, allowed bool) net.Conn {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close() })
	_ = client.SetDeadline(time.Now().Add(2 * time.Second))
	var ops workerOperations
	if allowed {
		ops.audioChat = fixtureV8Hello
	}
	go serveWorker(server, fixtureV2Hello, tr, "", ops)
	if err := writeWire(client, wireHello, []byte(fixtureV8Hello)); err != nil {
		t.Fatal(err)
	}
	kind, raw, err := readWire(client, 128)
	if allowed {
		if err != nil || kind != wireHelloAck || string(raw) != fixtureV8Hello {
			t.Fatalf("v8 handshake: kind=%d err=%v", kind, err)
		}
	} else if err != nil || kind != wireFailure || string(raw) != "go_worker_ipc_failure" {
		t.Fatalf("inactive v8 handshake: kind=%d err=%v", kind, err)
	}
	return client
}

func v8Post(t *testing.T, c net.Conn, model, key, op, body string) {
	t.Helper()
	raw, err := json.Marshal(workerStart{Version: 8, Model: model, Operation: op,
		Credential: key, Body: json.RawMessage(body)})
	if err != nil {
		t.Fatal(err)
	}
	if err = writeWire(c, wireStart, raw); err != nil {
		t.Fatal(err)
	}
}

func TestAudioChatV8OnlyAdmitsSyntheticOperationAndModel(t *testing.T) {
	var hits atomic.Int64
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer origin.Close()
	tr, err := NewLocalTransport(LocalTransportConfig{
		Authority: strings.TrimPrefix(origin.URL, "https://"), TLS: origin.Client().Transport.(*http.Transport).TLSClientConfig,
		FirstEvent: 3 * time.Second, Idle: time.Second, Connect: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	tr.transport.nonstreamDeadline = time.Second
	v8Pipe(t, tr.transport, false)
	for _, tc := range []struct{ name, model, key, op, body string }{
		{"stream", v8Model, v8Key, "audio_chat", `{"model":"stepaudio-2.5-chat","stream":true}`},
		{"other model", "step-5", v8Key, "audio_chat", `{"model":"step-5"}`},
		{"other op", v8Model, v8Key, "chat_nonstream", `{"model":"stepaudio-2.5-chat"}`},
		{"wrong body model", v8Model, v8Key, "audio_chat", `{"model":"step-5"}`},
		{"nonfixture key", v8Model, "nonfixture-token-not-permitted", "audio_chat", `{"model":"stepaudio-2.5-chat"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := v8Pipe(t, tr.transport, true)
			v8Post(t, c, tc.model, tc.key, tc.op, tc.body)
			k, raw, err := readWire(c, 64)
			if err != nil || k != wireFailure || string(raw) != "go_worker_ipc_failure" {
				t.Fatalf("invalid operation did not fail closed: kind=%d err=%v", k, err)
			}
		})
	}
	if hits.Load() != 0 {
		t.Fatal("invalid v8 operation reached origin")
	}
}

func TestAudioChatV8CancelClosesSingleOriginBeforeAndAfterHeaders(t *testing.T) {
	for _, sendHeaders := range []bool{false, true} {
		name := "header-wait"
		if sendHeaders {
			name = "partial-body-wait"
		}
		t.Run(name, func(t *testing.T) {
			started, closed := make(chan struct{}), make(chan struct{})
			var hits atomic.Int64
			origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if hits.Add(1) != 1 {
					http.Error(w, "duplicate request", 500)
					return
				}
				defer close(closed)
				if r.URL.Path != upstreamChatPath || r.Header.Get("Authorization") != "Bearer "+v8Key {
					t.Error("unexpected upstream route or key")
				}
				_, _ = io.Copy(io.Discard, r.Body)
				if sendHeaders {
					w.Header().Set("Content-Length", "128")
					w.WriteHeader(200)
					_, _ = w.Write([]byte(`{"incomplete"`))
					w.(http.Flusher).Flush()
				}
				close(started)
				<-r.Context().Done()
			}))
			defer origin.Close()
			tr, err := NewLocalTransport(LocalTransportConfig{
				Authority: strings.TrimPrefix(origin.URL, "https://"), TLS: origin.Client().Transport.(*http.Transport).TLSClientConfig,
				FirstEvent: 3 * time.Second, Idle: time.Second, Connect: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			tr.transport.nonstreamDeadline = 4 * time.Second
			c := v8Pipe(t, tr.transport, true)
			v8Post(t, c, v8Model, v8Key, "audio_chat", `{"model":"stepaudio-2.5-chat"}`)
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("origin never got POST")
			}
			if sendHeaders {
				k, _, err := readWire(c, 1024)
				if err != nil || k != wireHeaders {
					t.Fatalf("missing private header acknowledgment: kind=%d err=%v", k, err)
				}
			}
			_ = c.Close()
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("blocked origin did not cancel before timeout")
			}
			if hits.Load() != 1 {
				t.Fatal("origin was retried")
			}
		})
	}
}
