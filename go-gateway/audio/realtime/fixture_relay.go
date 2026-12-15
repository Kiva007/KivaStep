package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

var errFixtureRound = errors.New("realtime fixture incomplete")

// RunFixtureRound serializes the already-isolated protocol policy with a
// local WebSocket pair. The reserve callback must durably reserve and arm
// the round before it acknowledges. Finish is called once with a bounded,
// detached context, before a trusted terminal frame can reach the client.
// This is stricter than the Python's response.done-before-finish ordering.
func RunFixtureRound(parent context.Context, client *FixturePeer,
	dial func(context.Context) (net.Conn,error), reserve Reserve,
	finish func(context.Context, Decision) error) error {
	return RunRound(parent, client, dial, reserve, finish, func(raw []byte) bool {
		return !bytes.Contains(raw, []byte("synthetic-provider-fixture-not-a-secret"))
	})
}

// RunRound shares the conservative wire and settlement state machine with
// configured callers. The caller supplies the origin credential filter.
func RunRound(parent context.Context, client *FixturePeer,
	dial func(context.Context) (net.Conn,error), reserve Reserve,
	finish func(context.Context, Decision) error, originFrameOK func([]byte) bool) (err error) {
	if client == nil || dial == nil || reserve == nil || finish == nil || originFrameOK == nil {
		return errFixtureRound
	}
	ctx,cancel := context.WithTimeout(parent,180*time.Second)
	var state Round
	var goroutines sync.WaitGroup
	var origin *FixturePeer
	defer func(){
		cancel()
		_ = client.Close()
		if origin != nil { _ = origin.Close() }
		goroutines.Wait()
	}()
	stopClient := context.AfterFunc(ctx,func(){ _ = client.Close() })
	defer stopClient()
	persist := func(d Decision) error {
		writeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx),3*time.Second)
		defer stop()
		return finish(writeCtx,d)
	}
	lost := "origin"
	defer func(){
		if ctx.Err() == context.DeadlineExceeded { lost = "timeout" }
		if d := state.End(lost); d != nil {
			if e := persist(*d); err == nil { err = e }
		}
	}()
	pump := func(p *FixturePeer) <-chan wireEvent {
		ch := make(chan wireEvent)
		goroutines.Go(func(){
			defer close(ch)
			for {
				ev := p.read()
				select {
				case ch<-ev:
				case <-ctx.Done(): return
				}
				if ev.err != nil || ev.op == 8 { return }
			}
		})
		return ch
	}
	fromClient := pump(client)
	var fromOrigin <-chan wireEvent
	for {
		select {
		case <-ctx.Done(): return ctx.Err()
		case ev,ok := <-fromClient:
			if !ok || ev.op == 8 || ev.err != nil {
				lost = "client"
				if ev.err != nil && !errors.Is(ev.err,io.EOF) { return ev.err }
				return nil
			}
			switch ev.op {
			case 9:
				if err := client.write(10,ev.payload); err != nil { lost="client"; return err }
			case 1:
				obj,_ := decode(ev.payload)
				switch str(obj["type"]) {
				case "conversation.item.create","conversation.item.delete":
					// This proof is scoped to a single audio-only input
					// buffer. No arbitrary conversation item can transport
					// input audio ahead of a reservation.
					return PolicyError("realtime_fixture_event_unsupported")
				}
				frames,e := state.Client(ctx,ev.payload,reserve)
				if e != nil { return e }
				if len(frames)>0 && origin == nil {
					// Only the first valid session.update can yield a
					// frame when the origin has not been opened.
					up,e := dial(ctx)
					if e != nil { return e }
					stop := context.AfterFunc(ctx,func(){ _ = up.Close() })
					defer stop()
					origin = NewFixturePeer(up,up,true)
					fromOrigin = pump(origin)
				}
				for _,frame := range frames {
					if e := origin.WriteFixtureText(frame); e != nil { return e }
				}
			}
		case ev,ok := <-fromOrigin:
			if !ok || ev.op == 8 || ev.err != nil {
				if ev.err != nil && !errors.Is(ev.err,io.EOF) { return ev.err }
				return nil
			}
			switch ev.op {
			case 9:
				if err := origin.write(10,ev.payload); err != nil { return err }
			case 1:
				if !originFrameOK(ev.payload) { return errFixtureRound }
				obj,valid := decode(ev.payload)
				if !valid { return errFixtureRound }
				kind := str(obj["type"])
				if !state.started && kind != "session.created" && kind != "session.updated" { return errFixtureRound }
				if d := state.Server(ev.payload); d != nil {
					if err := persist(*d); err != nil { return err }
					if d.State == "settled" {
						if err := client.WriteFixtureText(ev.payload); err != nil { return err }
					}
					// Do not relay untrusted error body or success-like
					// events when a terminal isn't fit for settlement.
					safe,_ := json.Marshal(map[string]any{"type":"realtime.settlement",
						"status":d.State, "credits":d.Credits,"reason":d.Reason})
					return client.WriteFixtureText(safe)
				}
				if err := client.WriteFixtureText(ev.payload); err != nil { lost="client"; return err }
			}
		}
	}
}
