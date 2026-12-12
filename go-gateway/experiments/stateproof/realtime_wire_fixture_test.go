package stateproof

import (
	"bufio"
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/realtime"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const rtInit = "{\"type\":\"session.update\",\"session\":{\"turn_detection\":null}}"
const rtOpened = "{\"type\":\"session.created\"}"
const rtCommit = "{\"type\":\"input_audio_buffer.commit\"}"
const rtCreate = "{\"type\":\"response.create\",\"response\":{\"max_output_tokens\":5}}"
const rtAudioDone = "{\"type\":\"response.audio.done\"}"
const rtFinish = "{\"type\":\"response.done\",\"response\":{\"id\":\"resp_fixture_realtime\",\"status\":\"completed\",\"usage\":{\"input_tokens\":119,\"output_tokens\":12,\"total_tokens\":131,\"input_token_details\":{\"cached_tokens\":112}}}}"

func rtTestDial(t *testing.T, server *httptest.Server) *realtime.FixturePeer {
	t.Helper()
	u,_ := url.Parse(server.URL)
	netConn,err := net.DialTimeout("tcp",u.Host,4*time.Second)
	if err!=nil { t.Fatal(err) }
	t.Cleanup(func(){ _ = netConn.Close() })
	_ = netConn.SetDeadline(time.Now().Add(8*time.Second))
	_,err = fmt.Fprintf(netConn,"GET %s?model=%s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer ksm_fixture_b\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",rtFixturePath,realtime.Model,u.Host)
	if err!=nil { t.Fatal(err) }
	return rtCheckUpgrade(t,netConn)
}

func TestSyntheticRealtimeWSSQLiteSettlement(t *testing.T) {
	for _,tc := range []struct{
		name string
		deny,loss,truncated bool
	}{
		{name:"complete"},
		{name:"lost_finish_ack",loss:true},
		{name:"lost_origin",truncated:true},
		{name:"budget_denied",deny:true},
	}{
		t.Run(tc.name,func(t *testing.T){
			budget:=int64(5845+10)
			if tc.deny { budget=10 }
			state,witness:=audioSeed(t,budget)
			audio:=fmt.Sprintf("{\"type\":\"input_audio_buffer.append\",\"audio\":%q}",base64.StdEncoding.EncodeToString(make([]byte,336384)))
			var upgrades,creates,finishes atomic.Int64
			originExited:=make(chan struct{})
			origin:=httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
				defer close(originExited)
				upgrades.Add(1)
				if r.RequestURI!="/step_plan/v1/realtime?model=stepaudio-2.5-realtime" ||
					r.Header.Get("Authorization")!="Bearer synthetic-provider-fixture-not-a-secret" {
					t.Error("unexpected fixture request"); w.WriteHeader(400); return
				}
				accept,ok:=rtUpgradeHeader(r)
				if !ok { t.Error("unexpected fixture upgrade"); w.WriteHeader(400); return }
				conn,rw,err:=w.(http.Hijacker).Hijack()
				if err!=nil { t.Error(err); return }
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(8*time.Second))
				if _,err:=fmt.Fprintf(rw,"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n",accept); err!=nil {
					t.Error(err); return
				}
				// Coalesce the first unmasked origin frame with the HTTP
				// 101 to prove the original buffered reader survives.
				if _,err:=rw.Write(append([]byte{0x81,byte(len(rtOpened))},rtOpened...)); err!=nil { t.Error(err); return }
				if err:=rw.Flush();err!=nil { t.Error(err); return }
				peer:=realtime.NewFixturePeer(conn,rw.Reader,false)
				for i,want:=range []string{rtInit,audio,rtCommit,rtCreate} {
					got,err:=peer.ReadFixtureText()
					if tc.deny && i==1 {
						if err==nil { t.Error("denied audio reached origin") }
						return
					}
					if err!=nil || string(got)!=want { t.Errorf("origin frame %d did not match: %v",i,err); return }
					if i==1 {
						var phase string
						err:=witness.db.QueryRowContext(context.Background(),"SELECT phase FROM go_dispatch WHERE request_id=?",audioRowID).Scan(&phase)
						if err!=nil || phase!="send_intent" { t.Errorf("audio escaped before durable arm: %s %v",phase,err); return }
					}
				}
				creates.Add(1)
				if err:=peer.WriteFixtureText([]byte(rtAudioDone));err!=nil { t.Error(err); return }
				if tc.truncated { return }
				if err:=peer.WriteFixtureText([]byte(rtFinish));err!=nil { t.Error(err); return }
				if _,err:=peer.ReadFixtureText();err==nil { t.Error("extra downstream event replayed to origin") }
			}))
			t.Cleanup(origin.Close)
			roots:=x509.NewCertPool()
			roots.AddCert(origin.Certificate())
			tunnel,err:=chat.NewRealtimeWireFixture(strings.TrimPrefix(origin.URL,"https://"),roots,3*time.Second)
			if err!=nil { t.Fatal(err) }
			h:=realtimeHTTPFixture{enabled:true,state:state,slots:new(chat.Slots),origin:tunnel,afterCommit:func()error{
				finishes.Add(1)
				if tc.loss { return errors.New("synthetic lost commit acknowledgement") }
				return nil
			}}
			gateway:=httptest.NewServer(h)
			t.Cleanup(gateway.Close)
			peer:=rtTestDial(t,gateway)
			if err:=peer.WriteFixtureText([]byte(rtInit));err!=nil { t.Fatal(err) }
			got,err:=peer.ReadFixtureText()
			if err!=nil || string(got)!=rtOpened { t.Fatalf("origin hello did not survive upgrade: %v",err) }
			for _,out:=range []string{audio,rtCommit,rtCreate} {
				if err:=peer.WriteFixtureText([]byte(out));err!=nil { t.Fatal(err) }
			}
			if !tc.deny {
				if got,err:=peer.ReadFixtureText();err!=nil || string(got)!=rtAudioDone { t.Fatalf("missing audio event: %v",err) }
			}
			if !tc.deny && !tc.loss && !tc.truncated {
				got,err:=peer.ReadFixtureText()
				if err!=nil || string(got)!=rtFinish { t.Fatalf("expected one trusted terminal: %v",err) }
				row,err:=readAudioStored(witness)
				if err!=nil || row.status!="settled" || row.consumed.Int64!=1507 || !row.consumed.Valid {
					t.Fatalf("terminal preceded durable finish: %+v %v",row,err)
				}
				got,err=peer.ReadFixtureText()
				if err!=nil || !strings.Contains(string(got),"\"credits\":1507") { t.Fatalf("missing settlement event: %v",err) }
			}
			if _,err:=peer.ReadFixtureText();!errors.Is(err,io.EOF) { t.Fatalf("expected connection close, got %v",err) }
			select {
			case <-originExited:
			case <-time.After(3*time.Second):t.Fatal("origin did not close")
			}
			row,err:=readAudioStored(witness)
			if tc.deny {
				if !errors.Is(err,sql.ErrNoRows) || upgrades.Load()!=1 || creates.Load()!=0 || finishes.Load()!=0 {
					t.Fatalf("denied row or replay: %+v err=%v creates=%d finishes=%d",row,err,creates.Load(),finishes.Load())
				}
				return
			}
			if err!=nil || row.model!=realtime.Model || row.reserved!=5845 || upgrades.Load()!=1 || creates.Load()!=1 || finishes.Load()!=1 {
				t.Fatalf("unexpected durable round: %+v err=%v upgrades=%d creates=%d finishes=%d",row,err,upgrades.Load(),creates.Load(),finishes.Load())
			}
			if tc.truncated {
				if row.status!="unknown" || row.consumed.Valid || row.cacheRows!=0 { t.Fatalf("lost origin priced: %+v",row) }
			} else if row.status!="settled" || row.credits.Float64!=1507 || row.consumed.Int64!=1507 ||
				row.cacheRows!=1 || row.input.Int64!=119 || row.output.Int64!=12 {
				t.Fatalf("invalid round debit: %+v",row)
			}
		})
	}
}

func rtCheckUpgrade(t *testing.T,conn net.Conn) *realtime.FixturePeer {
	t.Helper()
	in := bufio.NewReader(conn)
	resp,err:=http.ReadResponse(in,&http.Request{Method:http.MethodGet})
	if err!=nil || resp.StatusCode!=101 ||
		resp.Header.Get("Sec-WebSocket-Accept")!="s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("real downstream protocol upgrade rejected: %v",err)
	}
	return realtime.NewFixturePeer(conn,in,true)
}
