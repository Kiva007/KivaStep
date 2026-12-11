package stateproof

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
	"github.com/Kiva007/KivaStep/go-gateway/messages"
	"github.com/Kiva007/KivaStep/go-gateway/probe"
)

const (
	wireChat = "/step_plan/v1/chat/completions"
	wireKey = "fixture-probe-wire-upstream"
	wireChatStart = "data: {\"id\":\"fixture-chat-wire\",\"model\":\"step-5\",\"choices\":[{\"delta\":{\"content\":\"synthetic result\"}}]}\n\n"
	wireChatEnd = "data: {\"id\":\"fixture-chat-wire\",\"model\":\"step-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":69,\"completion_tokens\":5,\"total_tokens\":74,\"prompt_tokens_details\":{\"cached_tokens\":30}}}\n\ndata: [DONE]\n\n"
)

type wireOpts struct {
	preFails, postFails, partial, cancel, fraction, rollback bool
	durable bool
}

type wireTrace struct {
	mu sync.Mutex
	events []string
}

func (l *wireTrace) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events,event)
}
func (l *wireTrace) inspect() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.events," ")
}

type wireWriter struct {
	http.ResponseWriter
	observe func()
}

func (w wireWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w wireWriter) Write(b []byte) (int,error) {
	if strings.Contains(string(b),"data: [DONE]") || strings.HasPrefix(string(b),"event: message_stop") {
		w.observe()
	}
	return w.ResponseWriter.Write(b)
}

type wireRow struct {
	state string
	reason, provider, probe sql.NullString
	debit, delta, pre, post, preMS, postMS sql.NullInt64
}

func readWireRow(t *testing.T, l *ledger) wireRow {
	t.Helper()
	var row wireRow
	err := l.db.QueryRowContext(context.Background(), "SELECT status,settle_reason,upstream_request_id,probe_status," +
		"consumed,probe_delta,probe_pre_remaining,probe_post_remaining,probe_pre_observed_at_ms,probe_post_observed_at_ms " +
		"FROM requests WHERE id=?", messageRowID).Scan(&row.state,&row.reason,&row.provider,&row.probe,&row.debit,&row.delta,&row.pre,&row.post,&row.preMS,&row.postMS)
	if err != nil { t.Fatalf("read wire row: %v",err) }
	return row
}

func runProbeRoute(t *testing.T, path string, opts wireOpts) {
	t.Helper()
	l, _ := seedMessagesFixture(t, 1500)
	ctx := context.Background()
	if opts.rollback {
		tx, err := l.db.BeginTx(ctx,nil)
		if err != nil { t.Fatal(err) }
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx,"CREATE TRIGGER fixture_reject_probe BEFORE UPDATE OF probe_status ON requests " +
			"BEGIN SELECT RAISE(ABORT, 'fixture accounting fault'); END")
		if err != nil { t.Fatal(err) }
		if err := tx.Commit(); err != nil { t.Fatal(err) }
	}
	var gets, posts, terminals atomic.Int64
	var trace wireTrace
	postEntered, releasePost := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func(){ close(releasePost) }) }
	defer release()
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+wireKey {
			t.Error("mock upstream auth was not the synthetic provider key")
			w.WriteHeader(401)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == probe.UsagePath:
			i := gets.Add(1)
			trace.add(fmt.Sprintf("GET%d",i))
			if opts.durable && i == 1 {
				phase, err := readDispatchPhase(ctx, l.db, messageRowID)
				if err != nil || phase != dispatchReserved {
					t.Errorf("pre-probe did not see committed reservation: %s / %v", phase, err)
				}
			}
			if i == 1 && opts.preFails || i == 2 && opts.postFails {
				w.WriteHeader(503)
				return
			}
			if opts.cancel && i == 2 {
				close(postEntered)
				select {
				case <-releasePost:
				case <-r.Context().Done():
					t.Error("post probe tied to disconnected caller")
					return
				}
			}
			remaining := "1000"
			if i == 2 {
				remaining = "983"
				if opts.fraction { remaining = "999.8" }
			}
			w.Header().Set("Content-Type","application/json")
			fmt.Fprintf(w,"{\"schema_version\":1,\"scope\":\"personal_account\",\"observed_at_ms\":%d,\"quota\":{\"state\":\"known\",\"allowed\":true,\"credit_buckets\":[{\"type\":\"daily\",\"total\":\"2000\",\"remaining\":%q}]}}", i, remaining)
		case r.Method == http.MethodPost && r.URL.Path == path:
			trace.add("POST")
			posts.Add(1)
			if opts.durable {
				phase, err := readDispatchPhase(ctx, l.db, messageRowID)
				if err != nil || phase != dispatchSendIntent {
					t.Errorf("model POST preceded durable intent: %s / %v", phase, err)
				}
			}
			if _, err := io.Copy(io.Discard,r.Body); err != nil {
				t.Error(err)
				return
			}
			w.Header().Set("Content-Type","text/event-stream")
			w.Header().Set("X-Request-Id","fixture-wire-origin")
			first, end := wireChatStart, wireChatEnd
			if path == messagePath { first, end = messageStart, messageDelta+messageStop }
			_, _ = io.WriteString(w,first)
			w.(http.Flusher).Flush()
			if opts.cancel {
				<-r.Context().Done()
			} else if !opts.partial {
				_, _ = io.WriteString(w,end)
			}
		default:
			t.Error("unexpected loopback path or method")
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(origin.Close)
	tlsConfig := origin.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsConfig.InsecureSkipVerify = false
	address := strings.TrimPrefix(origin.URL,"https://")
	probeClient, err := probe.NewLoopbackClient(address,tlsConfig.RootCAs)
	if err != nil { t.Fatal(err) }
	up, err := chat.NewLocalTransport(chat.LocalTransportConfig{Authority: address, MockKey: wireKey,
		TLS: tlsConfig, FirstEvent: 2*time.Second, Idle: 2*time.Second, Connect: 2*time.Second})
	if err != nil { t.Fatal(err) }
	a := &probeRouteAdmission{state:l,client:probeClient,mockKey:wireKey,durableDispatch:opts.durable}
	var handler http.Handler = &chat.Handler{Transport:up,Ledger:a}
	wantDebit := int64(394)
	if path == messagePath {
		handler = &messages.Handler{Transport:up,Ledger:a}
		wantDebit = 186
	}
	gatewayDone := make(chan struct{})
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		defer close(gatewayDone)
		handler.ServeHTTP(wireWriter{w,func(){
			terminals.Add(1)
			trace.add("TERMINAL")
			row := readWireRow(t,l)
			if opts.durable {
				phase, err := readDispatchPhase(ctx, l.db, messageRowID)
				if err != nil || phase != dispatchFinalized {
					t.Errorf("terminal preceded finalized intent: %s / %v", phase, err)
				}
			}
			if row.state != "settled" || !row.debit.Valid || row.debit.Int64 != wantDebit ||
				(!opts.preFails && (!row.delta.Valid || row.delta.Int64 != 17)) {
				t.Errorf("terminal preceded visible evidence and exact frame debit: %+v",row)
			}
		}},r)
	}))
	t.Cleanup(gateway.Close)
	reqCtx, cancel := context.WithTimeout(ctx,8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx,"POST",gateway.URL+path,strings.NewReader(messageRequest))
	if err != nil { t.Fatal(err) }
	req.Header.Set("Content-Type","application/json")
	req.Header.Set("Authorization","Bearer "+messageMemberKey)
	resp, err := gateway.Client().Do(req)
	if err != nil { t.Fatal(err) }
	defer resp.Body.Close()
	if resp.StatusCode != 200 { t.Fatalf("route status %d",resp.StatusCode) }
	if opts.cancel {
		if _, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil { t.Fatal(err) }
		cancel()
		select {
		case <-postEntered:
		case <-time.After(4*time.Second):
			t.Fatal("no detached post probe after disconnect")
		}
		// A real second writer may acquire the SQLite lock while post
		// network I/O is held, but cannot dispose an inflight row.
		otherCtx, stop := context.WithTimeout(ctx,time.Second)
		out, err := l.applyDisposal(otherCtx,messageRowID)
		stop()
		if err != nil || out.state != disposalUnchanged || readWireRow(t,l).state != "inflight" {
			t.Fatalf("premature disposition or network inside SQLite lock: %+v %v",out,err)
		}
		release()
	} else {
		if _, err := io.ReadAll(resp.Body); err != nil { t.Fatal(err) }
	}
	select {
	case <-gatewayDone:
	case <-time.After(5*time.Second):
		t.Fatal("synthetic gateway did not finish")
	}

	row := readWireRow(t,l)
	if posts.Load() != 1 {
		t.Fatalf("expected one POST, got %d",posts.Load())
	}
	switch {
	case opts.preFails:
		if row.state != "settled" || row.probe.Valid || row.delta.Valid || gets.Load() != 1 || trace.inspect() != "GET1 POST TERMINAL" {
			t.Fatalf("pre failure changed dispatch or fabricated a post: %+v %s",row,trace.inspect())
		}
	case opts.rollback:
		if row.state != "inflight" || row.debit.Valid || row.delta.Valid || row.probe.Valid ||
			terminals.Load() != 0 || gets.Load() != 2 || trace.inspect() != "GET1 POST GET2" {
			t.Fatalf("probe failure left partial commit or terminal: %+v %s",row,trace.inspect())
		}
		if opts.durable {
			phase, err := readDispatchPhase(ctx, l.db, messageRowID)
			if err != nil || phase != dispatchSendIntent {
				t.Fatalf("partial transaction changed intent: %s / %v", phase, err)
			}
			if err := l.recoverSynthetic(ctx); err != nil { t.Fatal(err) }
			out, err := l.applyDisposal(ctx, messageRowID)
			if err != nil || out.state != disposalReview || out.reason != "dispatch_outcome_unknown" {
				t.Fatalf("ambiguous request released after recovery: %+v / %v", out, err)
			}
		}
	case opts.postFails || opts.fraction || opts.cancel:
		wantStatus := "ok"
		if opts.postFails { wantStatus = "usage_error" } else if opts.fraction { wantStatus = "unmeasurable" }
		if row.state != "unknown" || !row.provider.Valid || row.debit.Valid ||
			!row.probe.Valid || row.probe.String != wantStatus || !row.pre.Valid ||
			row.delta.Valid == (opts.postFails || opts.fraction) ||
			terminals.Load() != 0 || gets.Load() != 2 || trace.inspect() != "GET1 POST GET2" {
			t.Fatalf("uncertain evidence incorrectly changed accounting: %+v %s",row,trace.inspect())
		}
	default:
		if row.state != "settled" || row.probe.String != "ok" || !row.debit.Valid || row.debit.Int64 != wantDebit ||
			row.pre.Int64 != 1000 || row.post.Int64 != 983 || row.preMS.Int64 != 1 || row.postMS.Int64 != 2 ||
			terminals.Load() != 1 || gets.Load() != 2 || trace.inspect() != "GET1 POST GET2 TERMINAL" {
			t.Fatalf("unexpected settled evidence: %+v %s",row,trace.inspect())
		}
	}
}

func TestSyntheticProbeRouteSettlement(t *testing.T) {
	t.Run("chat",func(t *testing.T){ runProbeRoute(t,wireChat,wireOpts{}) })
	t.Run("messages",func(t *testing.T){ runProbeRoute(t,messagePath,wireOpts{}) })
}

func TestSyntheticProbeRouteAdvisoryFailures(t *testing.T) {
	t.Run("pre",func(t *testing.T){ runProbeRoute(t,wireChat,wireOpts{preFails:true}) })
	t.Run("post",func(t *testing.T){ runProbeRoute(t,messagePath,wireOpts{postFails:true,partial:true}) })
	t.Run("fraction",func(t *testing.T){ runProbeRoute(t,wireChat,wireOpts{fraction:true,partial:true}) })
}

func TestSyntheticProbeRoutePostSurvivesClientCancel(t *testing.T) {
	runProbeRoute(t,messagePath,wireOpts{cancel:true})
}

func TestSyntheticProbeRouteAtomicRollback(t *testing.T) {
	runProbeRoute(t,wireChat,wireOpts{rollback:true})
}

func TestSyntheticDispatchIntentAtModelBoundary(t *testing.T) {
	t.Run("chat", func(t *testing.T) { runProbeRoute(t, wireChat, wireOpts{durable:true}) })
	t.Run("messages", func(t *testing.T) { runProbeRoute(t, messagePath, wireOpts{durable:true}) })
	t.Run("evidence_write_rolls_back_finish", func(t *testing.T) {
		runProbeRoute(t, wireChat, wireOpts{durable:true, rollback:true})
	})
}
